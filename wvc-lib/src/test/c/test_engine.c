// Runs queries through libwvlet's engine API. Run from wvc-lib/ (make c-engine).
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "wvlet.h"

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

int main(void) {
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

  expect(wvlet_engine_close(engine) == 0, "close the engine", NULL);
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
