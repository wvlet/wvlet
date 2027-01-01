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

// Arrays and schemas of the answers that the engine has not released yet
static atomic_int unreleased;

// Arrow answers: buffers and children are malloc'd and freed by these
static void release_test_array(struct ArrowArray *a) {
  for (int64_t i = 0; i < a->n_children; i++) {
    if (a->children[i]->release != NULL) a->children[i]->release(a->children[i]);
    free(a->children[i]);
  }
  free(a->children);
  for (int64_t i = 0; i < a->n_buffers; i++) free((void *)a->buffers[i]);
  free(a->buffers);
  a->release = NULL;
  atomic_fetch_sub(&unreleased, 1);
}

static void release_test_schema(struct ArrowSchema *s) {
  for (int64_t i = 0; i < s->n_children; i++) {
    if (s->children[i]->release != NULL) s->children[i]->release(s->children[i]);
    free(s->children[i]);
  }
  free(s->children);
  s->release = NULL;
  atomic_fetch_sub(&unreleased, 1);
}

static void make_array(struct ArrowArray *a, int64_t length, int64_t n_buffers) {
  memset(a, 0, sizeof(*a));
  a->length = length;
  a->n_buffers = n_buffers;
  a->buffers = calloc((size_t)n_buffers, sizeof(void *));
  a->release = release_test_array;
  atomic_fetch_add(&unreleased, 1);
}

static void make_schema(struct ArrowSchema *s, const char *format) {
  memset(s, 0, sizeof(*s));
  s->format = format;
  s->name = "";
  s->release = release_test_schema;
  atomic_fetch_add(&unreleased, 1);
}

static int valid(const struct ArrowArray *a, int64_t i) {
  const uint8_t *bits = (const uint8_t *)a->buffers[0];
  i += a->offset;
  return bits == NULL || (bits[i >> 3] >> (i & 7)) & 1;
}

static atomic_int arrow_calls;

// plus_one(x: long): x + 1, NULL for NULL
static void arrow_plus_one(void *user_data, struct ArrowArray *batch, struct ArrowSchema *schema,
                           struct ArrowArray *out, struct ArrowSchema *out_schema,
                           wvlet_function_call *call) {
  (void)user_data;
  atomic_fetch_add(&arrow_calls, 1);
  if (strcmp(schema->format, "+s") != 0 || batch->n_children != 1 ||
      strcmp(schema->children[0]->format, "l") != 0 ||
      strcmp(schema->children[0]->name, "x") != 0) {
    wvlet_function_set_error(call, "unexpected batch schema");
    return;
  }
  struct ArrowArray *x = batch->children[0];
  int64_t n = batch->length;
  const int64_t *values = (const int64_t *)x->buffers[1];
  make_array(out, n, 2);
  int64_t *result = malloc((size_t)(n > 0 ? n : 1) * sizeof(int64_t));
  uint8_t *bits = calloc((size_t)(n + 8) / 8, 1);
  for (int64_t i = 0; i < n; i++) {
    if (valid(x, i)) {
      result[i] = values[x->offset + i] + 1;
      bits[i >> 3] |= (uint8_t)(1 << (i & 7));
    } else {
      out->null_count++;
    }
  }
  out->buffers[0] = bits;
  out->buffers[1] = result;
  make_schema(out_schema, "l");
}

// shout(s: string): s with '!' appended
static void arrow_shout(void *user_data, struct ArrowArray *batch, struct ArrowSchema *schema,
                        struct ArrowArray *out, struct ArrowSchema *out_schema,
                        wvlet_function_call *call) {
  (void)user_data;
  (void)schema;
  (void)call;
  struct ArrowArray *s = batch->children[0];
  int64_t n = batch->length;
  const int32_t *offsets = (const int32_t *)s->buffers[1] + s->offset;
  const char *data = (const char *)s->buffers[2];
  make_array(out, n, 3);
  int32_t *out_offsets = malloc((size_t)(n + 1) * sizeof(int32_t));
  char *out_data = malloc((size_t)(offsets[n] - offsets[0] + n + 1));
  uint8_t *bits = calloc((size_t)(n + 8) / 8, 1);
  int32_t pos = 0;
  for (int64_t i = 0; i < n; i++) {
    out_offsets[i] = pos;
    if (valid(s, i)) {
      int32_t len = offsets[i + 1] - offsets[i];
      memcpy(out_data + pos, data + offsets[i], (size_t)len);
      pos += len;
      out_data[pos++] = '!';
      bits[i >> 3] |= (uint8_t)(1 << (i & 7));
    } else {
      out->null_count++;
    }
  }
  out_offsets[n] = pos;
  out->buffers[0] = bits;
  out->buffers[1] = out_offsets;
  out->buffers[2] = out_data;
  make_schema(out_schema, "u");
}

// A batch the host keeps past the call, as pyarrow's import does
static struct ArrowArray kept_batch;
static struct ArrowSchema kept_schema;

// pairs(x: long): (x, 1) and (x, 2) for each row, as a struct with input rows first
static void arrow_pairs(void *user_data, struct ArrowArray *batch, struct ArrowSchema *schema,
                        struct ArrowArray *out, struct ArrowSchema *out_schema,
                        wvlet_function_call *call) {
  (void)user_data;
  (void)call;
  int64_t n = batch->length;
  const int64_t *xs = (const int64_t *)batch->children[0]->buffers[1];
  int64_t offset = batch->children[0]->offset;
  make_array(out, 2 * n, 1);
  make_schema(out_schema, "+s");
  out->n_children = out_schema->n_children = 3;
  out->children = calloc(3, sizeof(struct ArrowArray *));
  out_schema->children = calloc(3, sizeof(struct ArrowSchema *));
  const char *formats[] = {"i", "l", "i"};
  for (int c = 0; c < 3; c++) {
    out->children[c] = malloc(sizeof(struct ArrowArray));
    make_array(out->children[c], 2 * n, 2);
    out->children[c]->buffers[1] = malloc((size_t)(2 * n + 1) * 8);
    out_schema->children[c] = malloc(sizeof(struct ArrowSchema));
    make_schema(out_schema->children[c], formats[c]);
  }
  int32_t *input = (int32_t *)out->children[0]->buffers[1];
  int64_t *x = (int64_t *)out->children[1]->buffers[1];
  int32_t *v = (int32_t *)out->children[2]->buffers[1];
  for (int64_t i = 0; i < n; i++) {
    for (int k = 0; k < 2; k++) {
      input[2 * i + k] = (int32_t)i;
      x[2 * i + k] = xs[offset + i] * 10;
      v[2 * i + k] = k + 1;
    }
  }
  // Move the batch out: the engine must not release it, and its memory stays valid
  if (kept_batch.release != NULL) kept_batch.release(&kept_batch);
  if (kept_schema.release != NULL) kept_schema.release(&kept_schema);
  kept_batch = *batch;
  kept_schema = *schema;
  batch->release = NULL;
  schema->release = NULL;
}

// Answers doubles for a long function
static void arrow_wrong_type(void *user_data, struct ArrowArray *batch, struct ArrowSchema *schema,
                             struct ArrowArray *out, struct ArrowSchema *out_schema,
                             wvlet_function_call *call) {
  (void)user_data;
  (void)schema;
  (void)call;
  make_array(out, batch->length, 2);
  out->buffers[1] = calloc((size_t)(batch->length + 1), sizeof(double));
  make_schema(out_schema, "g");
}

// Answers a table without rows whose string column has no buffers
static void arrow_no_rows(void *user_data, struct ArrowArray *batch, struct ArrowSchema *schema,
                          struct ArrowArray *out, struct ArrowSchema *out_schema,
                          wvlet_function_call *call) {
  (void)user_data;
  (void)batch;
  (void)schema;
  (void)call;
  make_array(out, 0, 1);
  make_schema(out_schema, "+s");
  out->n_children = out_schema->n_children = 2;
  out->children = calloc(2, sizeof(struct ArrowArray *));
  out_schema->children = calloc(2, sizeof(struct ArrowSchema *));
  const char *formats[] = {"i", "u"};
  for (int c = 0; c < 2; c++) {
    out->children[c] = malloc(sizeof(struct ArrowArray));
    make_array(out->children[c], 0, c + 2);
    out_schema->children[c] = malloc(sizeof(struct ArrowSchema));
    make_schema(out_schema->children[c], formats[c]);
  }
}

// Sets an error after it has answered
static void arrow_answers_and_fails(void *user_data, struct ArrowArray *batch,
                                    struct ArrowSchema *schema, struct ArrowArray *out,
                                    struct ArrowSchema *out_schema, wvlet_function_call *call) {
  arrow_plus_one(user_data, batch, schema, out, out_schema, call);
  wvlet_function_set_error(call, "failed after the answer");
}

static void arrow_fails(void *user_data, struct ArrowArray *batch, struct ArrowSchema *schema,
                        struct ArrowArray *out, struct ArrowSchema *out_schema,
                        wvlet_function_call *call) {
  (void)user_data;
  (void)batch;
  (void)schema;
  (void)out;
  (void)out_schema;
  wvlet_function_set_error(call, "arrow went wrong");
}

static void test_arrow(int64_t engine) {
  char *r = wvlet_engine_create_arrow_function(
      engine,
      "{\"name\":\"plus_one\",\"params\":[{\"name\":\"x\",\"type\":\"long\"}],\"returns\":\"long\"}",
      arrow_plus_one, NULL);
  expect(contains(r, "\"success\":true"), "register an Arrow scalar function", r);
  wvlet_free_string(r);
  r = wvlet_engine_query_json(engine,
                              "from [[1], [null], [41]] as t(x) | select plus_one(x) as y");
  expect(contains(r, "[[2],[null],[42]]"), "compute an Arrow function with NULLs", r);
  wvlet_free_string(r);
  r = wvlet_engine_query_json(
      engine,
      "from 'lineitem.parquet' | concat { from 'lineitem.parquet' } "
      "| agg _.count as n, (plus_one(l_orderkey) - l_orderkey).sum as s");
  if (r != NULL) {
    const char *rows = strstr(r, "\"rows\":[[");
    long n = 0, s = -1;
    if (rows != NULL) sscanf(rows, "\"rows\":[[%ld,%ld]]", &n, &s);
    expect(n > 10000 && n == s, "compute an Arrow function over many batches", r);
  }
  wvlet_free_string(r);
  expect(atomic_load(&arrow_calls) > 1, "call the Arrow callback once per batch", NULL);

  r = wvlet_engine_create_arrow_function(
      engine,
      "{\"name\":\"shout\",\"params\":[{\"name\":\"s\",\"type\":\"string\"}],"
      "\"returns\":\"string\"}",
      arrow_shout, NULL);
  wvlet_free_string(r);
  r = wvlet_engine_query_json(
      engine, "from [['héllo'], [null], ['']] as t(s) | select shout(s) as y");
  expect(contains(r, "[[\"héllo!\"],[null],[\"!\"]]"), "pass strings through Arrow", r);
  wvlet_free_string(r);

  r = wvlet_engine_create_arrow_function(
      engine,
      "{\"name\":\"pairs\",\"params\":[{\"name\":\"x\",\"type\":\"long\"}],"
      "\"columns\":[{\"name\":\"x10\",\"type\":\"long\"},{\"name\":\"v\",\"type\":\"int\"}]}",
      arrow_pairs, NULL);
  expect(contains(r, "\"success\":true"), "register an Arrow table function", r);
  wvlet_free_string(r);
  r = wvlet_engine_query_json(engine,
                              "from [[1], [2]] as t(x) | apply pairs(x) | select x, x10, v");
  expect(contains(r, "[[1,10,1],[1,10,2],[2,20,1],[2,20,2]]"), "apply an Arrow table function",
         r);
  wvlet_free_string(r);
  expect(kept_batch.release != NULL && kept_batch.length == 2 &&
             ((const int64_t *)kept_batch.children[0]->buffers[1])[1] == 2,
         "keep a moved batch past the call", NULL);
  kept_batch.release(&kept_batch);
  kept_schema.release(&kept_schema);

  r = wvlet_engine_create_arrow_function(
      engine, "{\"name\":\"wrong\",\"params\":[{\"name\":\"x\",\"type\":\"long\"}],\"returns\":\"long\"}",
      arrow_wrong_type, NULL);
  wvlet_free_string(r);
  r = wvlet_engine_query_json(engine, "select wrong(1)");
  expect(contains(r, "UDF_ERROR") && contains(r, "'g'"), "reject an answer of another format", r);
  wvlet_free_string(r);

  r = wvlet_engine_create_arrow_function(
      engine, "{\"name\":\"arrow_fails\",\"params\":[],\"returns\":\"long\"}", arrow_fails, NULL);
  wvlet_free_string(r);
  r = wvlet_engine_query_json(engine, "select arrow_fails()");
  expect(contains(r, "UDF_ERROR") && contains(r, "arrow went wrong"),
         "report an Arrow callback's error", r);
  wvlet_free_string(r);

  r = wvlet_engine_create_arrow_function(
      engine,
      "{\"name\":\"late\",\"params\":[{\"name\":\"x\",\"type\":\"long\"}],\"returns\":\"long\"}",
      arrow_answers_and_fails, NULL);
  wvlet_free_string(r);
  r = wvlet_engine_query_json(engine, "from [[1]] as t(x) | select late(x) as y");
  expect(contains(r, "UDF_ERROR") && contains(r, "failed after the answer"),
         "report an error that comes with an answer", r);
  wvlet_free_string(r);

  r = wvlet_engine_create_arrow_function(
      engine,
      "{\"name\":\"no_rows\",\"params\":[{\"name\":\"x\",\"type\":\"long\"}],"
      "\"columns\":[{\"name\":\"s\",\"type\":\"string\"}]}",
      arrow_no_rows, NULL);
  wvlet_free_string(r);
  r = wvlet_engine_query_json(engine, "from [[1], [2]] as t(x) | apply no_rows(x) | select x, s");
  expect(contains(r, "\"success\":true") && contains(r, "\"rows\":[]"),
         "read a string column without rows or buffers", r);
  wvlet_free_string(r);

  expect(atomic_load(&unreleased) == 0, "release every Arrow answer", NULL);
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

  test_arrow(engine);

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
