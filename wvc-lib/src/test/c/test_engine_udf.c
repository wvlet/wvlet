// User-defined functions computed by C callbacks. Run from wvc-lib/ (make c-udf).
#include <stdatomic.h>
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

static atomic_int calls;

// A scalar function answering 1 for every row: it counts the rows of the batch
// from its "size" field
static void ones(void *user_data, const char *batch, wvlet_function_call *call) {
  (void)user_data;
  atomic_fetch_add(&calls, 1);
  int size = atoi(strstr(batch, "\"size\":") + 7);
  char *out = malloc((size_t)size * 2 + 3);
  char *p = out;
  *p++ = '[';
  for (int i = 0; i < size; i++) {
    if (i > 0) *p++ = ',';
    *p++ = '1';
  }
  *p++ = ']';
  *p = '\0';
  wvlet_function_set_result(call, out);
  free(out);
}

// A table function giving two rows for the first input row; user_data is its tag
static void two_rows(void *user_data, const char *batch, wvlet_function_call *call) {
  (void)batch;
  char out[128];
  snprintf(out, sizeof(out), "{\"inputRows\":[0,0],\"columns\":[[\"%s\",\"%s\"],[1,2]]}",
           (const char *)user_data, (const char *)user_data);
  wvlet_function_set_result(call, out);
}

static void fails(void *user_data, const char *batch, wvlet_function_call *call) {
  (void)user_data;
  (void)batch;
  wvlet_function_set_error(call, "something went wrong");
}

static void answers_nothing(void *user_data, const char *batch, wvlet_function_call *call) {
  (void)user_data;
  (void)batch;
  (void)call;
}

int main(void) {
  int64_t engine = wvlet_engine_open("{\"baseDir\":\"../spec/tpch/data\"}");
  expect(engine > 0, "open an engine", NULL);

  char *r = wvlet_engine_create_function(
      engine, "{\"name\":\"one\",\"params\":[{\"name\":\"x\",\"type\":\"long\"}],\"returns\":\"long\"}",
      ones, NULL);
  expect(contains(r, "\"success\":true"), "register a scalar function", r);
  wvlet_free_string(r);

  // Each scan is a batch of its own, which the engine may compute on another thread
  r = wvlet_engine_query_json(
      engine,
      "from 'lineitem.parquet' | concat { from 'lineitem.parquet' } "
      "| agg _.count as n, one(l_orderkey).sum as s");
  expect(contains(r, "\"success\":true"), "call it over many batches", r);
  if (r != NULL) {
    const char *rows = strstr(r, "\"rows\":[[");
    long n = 0, s = -1;
    if (rows != NULL) sscanf(rows, "\"rows\":[[%ld,%ld]]", &n, &s);
    expect(n > 10000 && n == s, "sum one value per row", r);
  }
  wvlet_free_string(r);
  expect(atomic_load(&calls) > 1, "call the callback once per batch", NULL);

  static char tag[] = "t";
  r = wvlet_engine_create_function(
      engine,
      "{\"name\":\"pairs\",\"params\":[{\"name\":\"x\",\"type\":\"long\"}],"
      "\"columns\":[{\"name\":\"tag\",\"type\":\"string\"},{\"name\":\"v\",\"type\":\"int\"}]}",
      two_rows, tag);
  expect(contains(r, "\"success\":true"), "register a table function", r);
  wvlet_free_string(r);
  r = wvlet_engine_query_json(engine, "from [[10], [20]] as t(x) | apply pairs(x) | select x, tag, v");
  expect(contains(r, "[[10,\"t\",1],[10,\"t\",2]]"), "apply the table function", r);
  wvlet_free_string(r);

  r = wvlet_engine_create_function(
      engine, "{\"name\":\"fails\",\"params\":[],\"returns\":\"long\"}", fails, NULL);
  wvlet_free_string(r);
  r = wvlet_engine_query_json(engine, "select fails()");
  expect(contains(r, "UDF_ERROR") && contains(r, "something went wrong"),
         "report the callback's error", r);
  wvlet_free_string(r);

  r = wvlet_engine_create_function(
      engine, "{\"name\":\"silent\",\"params\":[],\"returns\":\"long\"}", answers_nothing, NULL);
  wvlet_free_string(r);
  r = wvlet_engine_query_json(engine, "select silent()");
  expect(contains(r, "UDF_ERROR"), "fail a callback that sets no result", r);
  wvlet_free_string(r);

  r = wvlet_engine_create_function(engine, "{\"name\":\"bad\"}", ones, NULL);
  expect(contains(r, "\"success\":false") && contains(r, "INVALID_ARGUMENT"),
         "reject an invalid spec", r);
  wvlet_free_string(r);

  expect(wvlet_engine_drop_function(engine, "one") == 0, "drop a function", NULL);
  r = wvlet_engine_query_json(engine, "select one(1)");
  expect(contains(r, "\"success\":false"), "a dropped function is gone", r);
  wvlet_free_string(r);

  expect(wvlet_engine_close(engine) == 0, "close the engine", NULL);
  expect(wvlet_engine_drop_function(engine, "pairs") == -1, "drop on a closed engine", NULL);

  if (failures > 0) {
    printf("%d check(s) failed\n", failures);
    return 1;
  }
  printf("All user-defined function checks passed\n");
  return 0;
}
