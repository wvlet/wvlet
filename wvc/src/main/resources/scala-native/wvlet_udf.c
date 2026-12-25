// Calls of user-defined functions that a libwvlet host registers with
// wvlet_engine_create_function (declared in wvc-lib's wvlet.h). WvcEngineLib
// calls the host's callback through wvlet_internal_call_function, a blocking
// extern call, so the Scala Native GC can run while the callback waits (e.g.
// for Python's GIL).

#include <stdlib.h>
#include <stdint.h>
#include <string.h>

#ifdef _WIN32
#define WVLET_UDF_EXPORT __declspec(dllexport)
#else
#define WVLET_UDF_EXPORT __attribute__((visibility("default")))
#endif

typedef struct wvlet_function_call {
    char *result;
    char *error;
} wvlet_function_call;

typedef void (*wvlet_function_callback)(void *user_data, const char *batch_json,
                                        wvlet_function_call *call);

typedef int (*wvlet_arrow_batch_callback)(void *user_data, const uint8_t *ipc_stream,
                                          int64_t size);

static char *wvlet_udf_copy(const char *s) {
    if (s == NULL) return NULL;
    size_t n = strlen(s) + 1;
    char *copy = (char *)malloc(n);
    if (copy != NULL) memcpy(copy, s, n);
    return copy;
}

WVLET_UDF_EXPORT void wvlet_function_set_result(wvlet_function_call *call,
                                                const char *json) {
    if (call == NULL) return;
    free(call->result);
    call->result = wvlet_udf_copy(json);
}

WVLET_UDF_EXPORT void wvlet_function_set_error(wvlet_function_call *call,
                                               const char *message) {
    if (call == NULL) return;
    free(call->error);
    call->error = wvlet_udf_copy(message == NULL ? "(no message)" : message);
}

// Runs one batch. Returns the answer (malloc'd), or NULL with *error set to
// the host's message (malloc'd), or NULL with *error NULL when the host set
// neither. The caller frees both.
char *wvlet_internal_call_function(void *callback, void *user_data,
                                   const char *batch_json, char **error) {
    wvlet_function_call call = {NULL, NULL};
    ((wvlet_function_callback)callback)(user_data, batch_json, &call);
    *error = call.error;
    if (call.error != NULL) {
        free(call.result);
        return NULL;
    }
    return call.result;
}

// The Arrow C Data Interface (https://arrow.apache.org/docs/format/CDataInterface.html),
// for functions registered with wvlet_engine_create_arrow_function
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

#endif

typedef void (*wvlet_arrow_function_callback)(void *user_data, struct ArrowArray *batch,
                                              struct ArrowSchema *batch_schema,
                                              struct ArrowArray *out,
                                              struct ArrowSchema *out_schema,
                                              wvlet_function_call *call);

// Release callbacks of the batches the engine exports: every format, name,
// buffer, child, and pointer array is malloc'd (or NULL in a batch the engine
// failed to fill), and children a consumer moved out (release NULL) are only
// freed
static void wvlet_udf_release_schema(struct ArrowSchema *schema) {
    for (int64_t i = 0; i < schema->n_children; i++) {
        struct ArrowSchema *child = schema->children[i];
        if (child == NULL) continue;
        if (child->release != NULL) child->release(child);
        free(child);
    }
    free(schema->children);
    free((void *)schema->format);
    free((void *)schema->name);
    schema->release = NULL;
}

static void wvlet_udf_release_array(struct ArrowArray *array) {
    for (int64_t i = 0; i < array->n_children; i++) {
        struct ArrowArray *child = array->children[i];
        if (child == NULL) continue;
        if (child->release != NULL) child->release(child);
        free(child);
    }
    free(array->children);
    for (int64_t i = 0; array->buffers != NULL && i < array->n_buffers; i++) {
        free((void *)array->buffers[i]);
    }
    free(array->buffers);
    array->release = NULL;
}

void *wvlet_internal_arrow_schema_release(void) { return (void *)wvlet_udf_release_schema; }

void *wvlet_internal_arrow_array_release(void) { return (void *)wvlet_udf_release_array; }

// Runs one batch: the host takes or leaves `batch` (the engine releases what
// it left) and moves its answer into `out`. Returns NULL, or the host's error
// (malloc'd), or "" (malloc'd) when the host set neither an answer nor an error.
// The caller releases `out` with wvlet_internal_arrow_release after reading it.
char *wvlet_internal_call_arrow_function(void *callback, void *user_data,
                                         struct ArrowArray *batch,
                                         struct ArrowSchema *batch_schema,
                                         struct ArrowArray *out,
                                         struct ArrowSchema *out_schema) {
    wvlet_function_call call = {NULL, NULL};
    memset(out, 0, sizeof(*out));
    memset(out_schema, 0, sizeof(*out_schema));
    ((wvlet_arrow_function_callback)callback)(user_data, batch, batch_schema, out, out_schema,
                                              &call);
    if (batch->release != NULL) batch->release(batch);
    if (batch_schema->release != NULL) batch_schema->release(batch_schema);
    free(call.result);
    if (call.error == NULL && (out->release == NULL || out_schema->release == NULL)) {
        call.error = wvlet_udf_copy("");
    }
    if (call.error != NULL) {
        if (out->release != NULL) out->release(out);
        if (out_schema->release != NULL) out_schema->release(out_schema);
    }
    return call.error;
}

// Releases a host's answer; blocking for the engine, as a release may take a
// host lock (Python's GIL)
void wvlet_internal_arrow_release(struct ArrowArray *array, struct ArrowSchema *schema) {
    if (array != NULL && array->release != NULL) array->release(array);
    if (schema != NULL && schema->release != NULL) schema->release(schema);
}

// Passes one Arrow IPC stream of a query result to the host
int wvlet_internal_call_arrow_batch(void *callback, void *user_data, const uint8_t *data,
                                    int64_t size) {
    return ((wvlet_arrow_batch_callback)callback)(user_data, data, size);
}
