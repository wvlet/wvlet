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
 * Integers and doubles are JSON numbers; decimals, dates, and timestamps are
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

/* Open an engine. config_json is a JSON object such as {"baseDir":"data"}
 * (relative paths resolve against baseDir), or NULL for the defaults.
 * Returns a positive handle, or 0 when config_json is not valid. */
WVLET_API int64_t wvlet_engine_open(const char *config_json);

/* Run Wvlet statements and return the rows of the last query as a JSON
 * response. Text with no query gives empty columns and rows. An engine is one
 * session: tables saved by `save to`, the database chosen by `use`, and
 * definitions such as `model orders = { from 'orders.parquet' }` stay visible
 * to later calls, and a later definition of a name replaces the earlier one. */
WVLET_API char *wvlet_engine_query_json(int64_t engine, const char *query);

/* Close an engine. Returns 0, or -1 for an unknown or closed handle. */
WVLET_API int wvlet_engine_close(int64_t engine);

/* Release a string returned by this library. NULL is ignored. */
WVLET_API void wvlet_free_string(char *str);

/* Compile entry points. json is a JSON array of wvc command-line arguments. */
WVLET_API int wvlet_compile_main(const char *json);
WVLET_API char *wvlet_compile_query(const char *json);
/* Returns {"success":true,"sql":"..."} or an error response. */
WVLET_API char *wvlet_compile_query_json(const char *json);

#ifdef __cplusplus
}
#endif

#endif /* WVLET_H */
