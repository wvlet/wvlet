// Runs queries through libwvlet's engine API. Run from wvc-lib/ (make c-engine).
#include <pthread.h>
#include <spawn.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/wait.h>
#include <unistd.h>

#include "wvlet.h"

extern char **environ;

static int failures = 0;

static void expect(int cond, const char *what, const char *json) {
  if (cond) {
    printf("ok: %s\n", what);
  } else {
    printf("FAILED: %s\n  response: %s\n", what, json ? json : "(null)");
    failures++;
  }
}

static int contains(const char *json, const char *s) {
  return json != NULL && strstr(json, s) != NULL;
}

/* Every Arrow IPC stream begins with the continuation marker 0xFFFFFFFF */
static int count_arrow_bytes(void *user_data, const uint8_t *ipc_stream, int64_t size) {
  if (size < 8 || memcmp(ipc_stream, "\xff\xff\xff\xff", 4) != 0) return 1;
  *(int64_t *)user_data += size;
  return 0;
}

static int stop_reading(void *user_data, const uint8_t *ipc_stream, int64_t size) {
  (void)user_data;
  (void)ipc_stream;
  (void)size;
  return 1;
}

static void *query_in_thread(void *arg) {
  int64_t engine = *(int64_t *)arg;
  char *r = wvlet_engine_query_json(engine, "from nation | agg _.count as n");
  expect(contains(r, "\"success\":true") && contains(r, "[[25]]"),
         "query from a second host thread", r);
  wvlet_free_string(r);
  return NULL;
}

static atomic_int slow_query_ended;

static void *slow_query(void *arg) {
  // Runs for minutes unless cancelled
  char *r = wvlet_engine_query_json(
      *(int64_t *)arg,
      "from tpch.sf1.lineitem as a join tpch.sf1.lineitem as b on a.l_orderkey < b.l_partkey "
      "and a.l_comment < b.l_comment agg _.count as c");
  atomic_store(&slow_query_ended, 1);
  return r;
}

static void test_cancel(int64_t engine) {
  pthread_t thread;
  pthread_create(&thread, NULL, slow_query, &engine);
  // A cancel before the query starts does nothing, so cancel until it ends
  int cancelled = 0;
  for (int i = 0; i < 600 && !atomic_load(&slow_query_ended); i++) {
    usleep(100 * 1000);
    cancelled = wvlet_engine_cancel(engine);
  }
  expect(cancelled == 0, "cancel from another thread", NULL);
  if (!atomic_load(&slow_query_ended)) {
    printf("FAILED: the cancelled query still runs after a minute\n");
    exit(1);
  }
  void *r = NULL;
  pthread_join(thread, &r);
  expect(contains(r, "QUERY_CANCELLED"), "fail the cancelled query", r);
  wvlet_free_string(r);
  r = wvlet_engine_query_json(engine, "select 1 as x");
  expect(contains(r, "[[1]]"), "query after a cancel", r);
  wvlet_free_string(r);
}

static void test_params(int64_t engine) {
  char *r = wvlet_engine_query_json_with(
      engine, "select ? as s, ? as n, ? as z, ? as d, '?' as q",
      "{\"params\":[\"it's '; -- \\\"日本\",-5,null,{\"type\":\"date\",\"value\":\"2026-01-31\"}]}");
  expect(contains(r, "[[\"it's '; -- \\\"日本\",-5,null,\"2026-01-31\",\"?\"]]"),
         "bind parameters", r);
  wvlet_free_string(r);

  r = wvlet_engine_query_json_with(engine, "SELECT count(*) AS n FROM nation WHERE n_name = ?",
                                   "{\"params\":[\"JAPAN\"],\"language\":\"sql\"}");
  expect(contains(r, "[[1]]"), "bind a parameter of SQL", r);
  wvlet_free_string(r);

  r = wvlet_engine_query_json_with(engine, "select ? as x", "{\"parms\":[1]}");
  expect(contains(r, "INVALID_ARGUMENT") && contains(r, "parms"), "reject an unknown option", r);
  wvlet_free_string(r);

  r = wvlet_engine_query_json(engine, NULL);
  expect(contains(r, "INVALID_ARGUMENT"), "reject a NULL query", r);
  wvlet_free_string(r);

  int64_t arrow_bytes = 0;
  r = wvlet_engine_query_arrow_with(engine, "from nation where n_regionkey = ?",
                                    "{\"params\":[1]}", count_arrow_bytes, &arrow_bytes);
  expect(contains(r, "\"success\":true") && arrow_bytes > 0, "bind parameters of an Arrow query",
         r);
  wvlet_free_string(r);
}

/* Opens the database and returns the handle, or 0 */
static int64_t open_database(const char *dir) {
  char config[512];
  snprintf(config, sizeof(config), "{\"database\":\"%s/my-db\"}", dir);
  char *r = wvlet_engine_open_json(config);
  long long engine = 0;
  if (r != NULL) sscanf(r, "{\"success\":true,\"engine\":%lld}", &engine);
  expect(engine > 0, "open a database", r);
  wvlet_free_string(r);
  return engine;
}

/* Run as `test-c-engine read <folder>`: a process of its own reads the table */
static int read_database(const char *dir) {
  int64_t engine = open_database(dir);
  char *r = wvlet_engine_query_json(engine, "from items order by id");
  expect(contains(r, "[[1,\"apple\"],[2,\"pear\"]]"), "read the table in a second process", r);
  wvlet_free_string(r);
  wvlet_engine_close(engine);
  return failures;
}

/* Runs this program again with `env` and returns whether it succeeded */
static int run_again(const char *program, const char *mode, const char *dir, char **env) {
  // Without a shell, which would lose DYLD_LIBRARY_PATH on macOS
  char *args[] = {(char *)program, (char *)mode, (char *)dir, NULL};
  pid_t pid = 0;
  int status = -1;
  fflush(stdout);
  if (posix_spawn(&pid, program, NULL, NULL, args, env) == 0) waitpid(pid, &status, 0);
  return status == 0;
}

/* Run as `test-c-engine record <folder>`, with WVLET_HOME=<folder> */
static int record_queries(const char *dir) {
  int64_t engine = wvlet_engine_open(NULL);
  wvlet_free_string(wvlet_engine_query_json(engine, "select 1 as recorded"));
  wvlet_engine_close(engine);
  engine = wvlet_engine_open("{\"history\":false}");
  wvlet_free_string(wvlet_engine_query_json(engine, "select 2 as not_recorded"));
  char query[512];
  snprintf(query, sizeof(query), "import database '%s/history' as history", dir);
  wvlet_free_string(wvlet_engine_query_json(engine, query));
  char *r = wvlet_engine_query_json(
      engine, "from history.queries select query, status, client, row_count");
  expect(contains(r, "[[\"select 1 as recorded\",\"succeeded\",\"c\",1]]"),
         "read the query history", r);
  wvlet_free_string(r);
  wvlet_engine_close(engine);
  return failures;
}

static void test_history(const char *program) {
  char dir[] = "/tmp/wvlet-c-history-XXXXXX";
  expect(mkdtemp(dir) != NULL, "make a home folder", NULL);
  char home[256];
  snprintf(home, sizeof(home), "WVLET_HOME=%s", dir);
  // A new environment, since the library may keep a copy of this process's
  char *env[1024];
  int n = 0;
  for (char **e = environ; *e != NULL && n < 1020; e++) {
    if (strncmp(*e, "WVLET_H", 7) != 0) env[n++] = *e;
  }
  env[n++] = home;
  env[n] = NULL;
  expect(run_again(program, "record", dir, env), "record queries in a process", NULL);
  char command[1024];
  snprintf(command, sizeof(command), "rm -r '%s'", dir);
  if (system(command) != 0) printf("could not remove %s\n", dir);
}

static void test_database(const char *program) {
  char dir[] = "/tmp/wvlet-c-engine-XXXXXX";
  expect(mkdtemp(dir) != NULL, "make a folder", NULL);
  int64_t engine = open_database(dir);
  char *r = wvlet_engine_query_json(
      engine, "from [[1, 'apple'], [2, 'pear']] as t(id, name)\nsave to items");
  expect(contains(r, "\"success\":true"), "save a table", r);
  wvlet_free_string(r);
  wvlet_engine_close(engine);

  expect(run_again(program, "read", dir, environ), "run a second process", NULL);

  char command[1024];
  snprintf(command, sizeof(command), "rm -r '%s'", dir);
  if (system(command) != 0) printf("could not remove %s\n", dir);

  r = wvlet_engine_open_json("{\"database\":\"../spec/tpch/data/nation.parquet\"}");
  expect(contains(r, "\"success\":false") && contains(r, "nation.parquet"),
         "say why a database can't open", r);
  wvlet_free_string(r);
}

static void test_compile(void) {
  char *sql = wvlet_compile_query("[\"-q\",\"select 1 as x\"]");
  expect(contains(sql, "select 1 as x"), "compile to SQL text", sql);
  wvlet_free_string(sql);
  sql = wvlet_compile_query("[\"-w\",\"../spec/basic\",\"-q\",\"from person\"]");
  expect(contains(sql, "person.json"), "compile with a working folder", sql);
  wvlet_free_string(sql);
  sql = wvlet_compile_query("[\"-q\",\"from [[1]] as t(a)\\nselect a a a\"]");
  expect(sql != NULL && sql[0] == '\0', "answer an empty text for a wrong query", sql);
  wvlet_free_string(sql);

  expect(wvlet_compile_main("[\"compile\",\"select 1\"]") == 0, "run a command", NULL);
  expect(wvlet_compile_main("[\"compile\",\"select a a a\"]") == 1,
         "return 1 for a failed command, and go on", NULL);
  expect(wvlet_compile_main("[\"native-check\",\"server\"]") == 1,
         "return 1 for a command that only the JVM runs", NULL);

  char *r = wvlet_compile_query_json("[\"-q\",\"select 1 as x\"]");
  expect(contains(r, "\"success\":true") && contains(r, "1 as x"), "compile to SQL", r);
  wvlet_free_string(r);

  r = wvlet_compile_query_json("[\"-q\",\"model m = { from [[1]] as t(a) }\"]");
  expect(contains(r, "\"success\":true") && contains(r, "\"sql\":\"\""),
         "compile definitions to no SQL", r);
  wvlet_free_string(r);

  r = wvlet_compile_query_json("[\"-q\",\"from [[1]] as t(a)\\nselect a a a\"]");
  expect(contains(r, "\"success\":false") && contains(r, "\"statusCode\":\"PARTIAL_QUERY_NOT_FOUND\"") &&
             contains(r, "\"line\":2,\"column\":10"),
         "report a compile error with its place", r);
  wvlet_free_string(r);
}

int main(int argc, char **argv) {
  if (argc == 3 && strcmp(argv[1], "read") == 0) return read_database(argv[2]);
  if (argc == 3 && strcmp(argv[1], "record") == 0) return record_queries(argv[2]);
  test_compile();
  int64_t engine = wvlet_engine_open("{\"baseDir\":\"../spec/tpch/data\"}");
  expect(engine > 0, "open an engine", NULL);

  char *r = wvlet_engine_query_json(
      engine, "model nation = { from 'nation.parquet' }");
  expect(contains(r, "\"success\":true"), "define a model over a Parquet file", r);
  wvlet_free_string(r);

  r = wvlet_engine_query_json(
      engine, "from nation where n_regionkey = 1 | agg _.count as n");
  expect(contains(r, "\"success\":true") &&
             contains(r, "{\"name\":\"n\",\"type\":\"long\"}") &&
             contains(r, "[[5]]"),
         "query the model in a later call", r);
  wvlet_free_string(r);

  // UTF-8 in both directions
  r = wvlet_engine_query_json(engine, "select '日本語 ✓' as s");
  expect(contains(r, "[[\"日本語 ✓\"]]"), "return non-ASCII strings", r);
  wvlet_free_string(r);

  int64_t arrow_bytes = 0;
  r = wvlet_engine_query_arrow(engine, "from nation", count_arrow_bytes, &arrow_bytes);
  expect(contains(r, "\"success\":true") && arrow_bytes > 0, "return rows as Arrow IPC streams", r);
  wvlet_free_string(r);

  r = wvlet_engine_query_arrow(engine, "from nation", stop_reading, NULL);
  expect(contains(r, "\"success\":false") && contains(r, "QUERY_CANCELLED"),
         "stop an Arrow result from its callback", r);
  wvlet_free_string(r);

  r = wvlet_engine_query_json(engine, "from no_such_table");
  expect(contains(r, "\"success\":false") && contains(r, "\"statusCode\""),
         "report an error", r);
  wvlet_free_string(r);

  pthread_t thread;
  pthread_create(&thread, NULL, query_in_thread, &engine);
  pthread_join(thread, NULL);

  test_params(engine);
  test_cancel(engine);
  test_database(argv[0]);
  test_history(argv[0]);

  expect(wvlet_engine_close(engine) == 0, "close the engine", NULL);
  expect(wvlet_engine_cancel(engine) == -1, "reject a cancel of a closed engine", NULL);
  expect(wvlet_engine_close(engine) == -1, "close it again", NULL);
  r = wvlet_engine_query_json(engine, "select 1");
  expect(contains(r, "\"success\":false"), "reject a closed engine", r);
  wvlet_free_string(r);

  expect(wvlet_engine_open("{not json") == 0, "reject an invalid config", NULL);

  if (failures > 0) {
    printf("%d check(s) failed\n", failures);
    return 1;
  }
  printf("All engine checks passed\n");
  return 0;
}
