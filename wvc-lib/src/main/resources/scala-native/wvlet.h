/*
 * libwvlet: compile Wvlet queries to SQL, or run them in-process on the Wvlet
 * engine.
 *
 * Strings are NUL-terminated UTF-8. Every returned `char *` is allocated by
 * the library; release it with wvlet_free_string. Any thread may call these
 * functions. Calls on one engine run one at a time; open an engine per thread
 * to run queries in parallel.
 *
 * Run API responses are JSON objects with a "success" field:
 *   {"success":true,"result":{"columns":[{"name":"n","type":"long"}],"rows":[[1]]}}
 *   {"success":false,"error":{"statusCode":"...","message":"...","location":{...}}}
 * Integers and doubles are JSON numbers, but NaN and infinities are the strings
 * "NaN", "Infinity", and "-Infinity"; decimals, dates, and timestamps are
 * strings; NULL is null.
 */
#ifndef WVLET_H
#define WVLET_H

#include <stdint.h>

/* The library defines WVLET_API to export these symbols */
#ifndef WVLET_API
#define WVLET_API
#endif

#ifdef __cplusplus
extern "C" {
#endif

/* Open an engine. config_json is a JSON object of options, or NULL for the
 * defaults:
 *   {"baseDir":"data","database":"mydb","profile":"prod"}
 *   - baseDir: the folder that relative paths resolve against
 *   - database: the L-Store database to keep tables in, a folder or an
 *     object-store URI. It is created if missing. Without it, tables live in
 *     memory
 *   - profile: a profile of ~/.wvlet/profiles.json
 *   - history: false keeps the engine's queries out of the query history in
 *     ~/.wvlet, where they are recorded by default
 *   - client: the name of the program in the query history
 * Returns a positive handle, or 0 when the engine can't open. */
WVLET_API int64_t wvlet_engine_open(const char *config_json);

/* Open an engine as wvlet_engine_open does, returning the handle or the reason
 * it can't open: {"success":true,"engine":1} or an error response. */
WVLET_API char *wvlet_engine_open_json(const char *config_json);

/* Run Wvlet statements and return the rows of the last query as a JSON
 * response. Text with no query gives empty columns and rows. An engine is one
 * session: tables saved by `save to`, the database chosen by `use`, and
 * definitions such as `model orders = { from 'orders.parquet' }` stay visible
 * to later calls, and a later definition of a name replaces the earlier one. */
WVLET_API char *wvlet_engine_query_json(int64_t engine, const char *query);

/* Run statements as wvlet_engine_query_json does, with a JSON object of options
 * (NULL for none):
 *   {"params":["pear",3,null,{"type":"date","value":"2026-01-31"}],"language":"sql"}
 *   - params: the values of the text's `?` parameters, in order. They are bound
 *     as typed values, so quotes in a string need no escaping. The types of an
 *     object are decimal, double, date, time, timestamp, and timestamptz
 *   - language: wvlet (the default), sql, or auto */
WVLET_API char *wvlet_engine_query_json_with(int64_t engine, const char *query,
                                             const char *options_json);

/* Stop the query that another thread runs on the engine; it then fails with
 * QUERY_CANCELLED, and the engine stays usable. Does nothing when no query
 * runs. Returns 0, or -1 for an unknown or closed handle. */
WVLET_API int wvlet_engine_cancel(int64_t engine);

/* Receives a part of a query result: `size` bytes at `ipc_stream`, valid only
 * during the call, are a complete Apache Arrow IPC stream (schema, record
 * batches, end-of-stream marker). Return 0 to go on, or another value to stop
 * reading, which fails the query with QUERY_CANCELLED. */
typedef int (*wvlet_arrow_batch_callback)(void *user_data, const uint8_t *ipc_stream,
                                          int64_t size);

/* Run Wvlet statements as wvlet_engine_query_json does, passing the rows of the
 * last query to `callback` as Arrow instead of JSON. The callback is called on
 * this thread, in row order, at least once for a query that succeeds, and must
 * not close the engine. Returns {"success":true} or an error response. */
WVLET_API char *wvlet_engine_query_arrow(int64_t engine, const char *query,
                                         wvlet_arrow_batch_callback callback,
                                         void *user_data);

/* wvlet_engine_query_arrow with the options of wvlet_engine_query_json_with. */
WVLET_API char *wvlet_engine_query_arrow_with(int64_t engine, const char *query,
                                              const char *options_json,
                                              wvlet_arrow_batch_callback callback,
                                              void *user_data);

/* User-defined functions: the host computes them for queries of one engine.
 *
 * The engine calls a function's callback once per batch of rows, from its own
 * threads, possibly several at once. batch_json holds one array of values per
 * parameter and is valid only during the call:
 *   {"size":3,"columns":[["a","b",null],[1,2,3]]}
 * The callback answers with wvlet_function_set_result before it returns:
 *   - a scalar function: a JSON array of one value per row, e.g. [0.5,1.5,null]
 *   - a table function: {"inputRows":[0,0,2],"columns":[["x","y","z"],[1,2,1]]},
 *     where output row i belongs to input row inputRows[i] (ascending), with
 *     one array per declared column
 * or calls wvlet_function_set_error, which fails the query with UDF_ERROR.
 * Values are encoded as in query results; NaN and infinities are the strings
 * "NaN", "Infinity", and "-Infinity". A callback must not use the engine that
 * calls it, whose query is still running; other engines are fine. */
typedef struct wvlet_function_call wvlet_function_call;
typedef void (*wvlet_function_callback)(void *user_data, const char *batch_json,
                                        wvlet_function_call *call);

/* Register a function, replacing one of the same name. spec_json declares it:
 *   {"name":"score","params":[{"name":"text","type":"string"}],"returns":"double"}
 * or, for a table function that queries call with `apply f(args)`, "columns"
 * instead of "returns":
 *   {"name":"tokens","params":[{"name":"text","type":"string"}],
 *    "columns":[{"name":"token","type":"string"},{"name":"pos","type":"int"}]}
 * Types: boolean, int, long, double, string, date, timestamp. Add
 * "deterministic":true when equal arguments always give equal results.
 * callback and user_data must stay valid until the function is dropped or the
 * engine is closed. Returns {"success":true} or an error response. */
WVLET_API char *wvlet_engine_create_function(int64_t engine, const char *spec_json,
                                             wvlet_function_callback callback,
                                             void *user_data);

/* Remove a function. Returns 0, or -1 for an unknown or closed handle. */
WVLET_API int wvlet_engine_drop_function(int64_t engine, const char *name);

/* Answer a callback's batch; the library copies json. */
WVLET_API void wvlet_function_set_result(wvlet_function_call *call, const char *json);

/* Fail a callback's batch with a message; the library copies it. */
WVLET_API void wvlet_function_set_error(wvlet_function_call *call, const char *message);

/* Vectorized functions over the Arrow C Data Interface
 * (https://arrow.apache.org/docs/format/CDataInterface.html), with no JSON in
 * between. Arrow formats per type: boolean "b", int "i", long "l", double "g",
 * string "u" (answers may also use "U"), date "tdD", timestamp "tsu:".
 *
 * batch is a struct array ("+s") of one child per parameter, named after it,
 * and length rows. The callback may move batch and batch_schema into its own
 * arrays (e.g. pyarrow's import) and keep them; the engine releases whatever
 * it leaves. The callback moves its answer into out and out_schema:
 *   - a scalar function: an array of one value per row
 *   - a table function: a struct array whose first child is the input row of
 *     each output row (int32 or int64, ascending), followed by one child per
 *     declared column
 * or calls wvlet_function_set_error. The engine releases the answer after
 * reading it. Answers of another format fail the query with UDF_ERROR; cast
 * them first. The threading rules of wvlet_function_callback apply. */
#ifndef ARROW_C_DATA_INTERFACE
#define ARROW_C_DATA_INTERFACE

#define ARROW_FLAG_DICTIONARY_ORDERED 1
#define ARROW_FLAG_NULLABLE 2
#define ARROW_FLAG_MAP_KEYS_SORTED 4

struct ArrowSchema {
  const char *format;
  const char *name;
  const char *metadata;
  int64_t flags;
  int64_t n_children;
  struct ArrowSchema **children;
  struct ArrowSchema *dictionary;
  void (*release)(struct ArrowSchema *);
  void *private_data;
};

struct ArrowArray {
  int64_t length;
  int64_t null_count;
  int64_t offset;
  int64_t n_buffers;
  int64_t n_children;
  const void **buffers;
  struct ArrowArray **children;
  struct ArrowArray *dictionary;
  void (*release)(struct ArrowArray *);
  void *private_data;
};

#endif /* ARROW_C_DATA_INTERFACE */

typedef void (*wvlet_arrow_function_callback)(void *user_data, struct ArrowArray *batch,
                                              struct ArrowSchema *batch_schema,
                                              struct ArrowArray *out,
                                              struct ArrowSchema *out_schema,
                                              wvlet_function_call *call);

/* Register a function computed over Arrow batches, declared by spec_json as
 * for wvlet_engine_create_function. Returns {"success":true} or an error
 * response. */
WVLET_API char *wvlet_engine_create_arrow_function(int64_t engine, const char *spec_json,
                                                   wvlet_arrow_function_callback callback,
                                                   void *user_data);

/* Close an engine. Returns 0, or -1 for an unknown or closed handle. */
WVLET_API int wvlet_engine_close(int64_t engine);

/* Release a string returned by this library. NULL is ignored. */
WVLET_API void wvlet_free_string(char *str);

/* Compile entry points. json is a JSON array of command-line arguments. */
/* Runs a command of the wvlet CLI, such as ["compile","select 1"], which prints
 * to the standard output. Returns its exit code: 0, or 1 if it failed. */
WVLET_API int wvlet_compile_main(const char *json);
/* Returns the SQL of a query, such as ["-q","select 1"], with the options -w
 * (working folder), -f (file), and -t (target database). An error gives an empty
 * string, as does a text without a query; wvlet_compile_query_json tells why. */
WVLET_API char *wvlet_compile_query(const char *json);
/* Returns {"success":true,"sql":"..."} or an error response. */
WVLET_API char *wvlet_compile_query_json(const char *json);

#ifdef __cplusplus
}
#endif

#endif /* WVLET_H */
