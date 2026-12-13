// Calls of user-defined functions that a libwvlet host registers with
// wvlet_engine_create_function (declared in wvc-lib's wvlet.h). WvcEngineLib
// calls the host's callback through wvlet_internal_call_function, a blocking
// extern call, so the Scala Native GC can run while the callback waits (e.g.
// for Python's GIL).

#include <stdlib.h>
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
