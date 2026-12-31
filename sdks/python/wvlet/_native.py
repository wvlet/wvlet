#
# Copyright 2024 wvlet.org
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

"""Loads the bundled libwvlet for the current platform."""

import ctypes
import os
import platform
from typing import Optional, Tuple

_LIB_PATHS = {
    ('Linux', 'x86_64'): 'linux_x86_64/libwvlet.so',
    ('Linux', 'aarch64'): 'linux_aarch64/libwvlet.so',
    ('Darwin', 'arm64'): 'darwin_arm64/libwvlet.dylib',
    # Windows reports AMD64 / ARM64, and its DLLs have no lib prefix
    ('Windows', 'AMD64'): 'windows_x86_64/wvlet.dll',
    ('Windows', 'ARM64'): 'windows_arm64/wvlet.dll',
}


# The callback type of wvlet_engine_create_function: (user_data, batch_json, call)
FUNCTION_CALLBACK = ctypes.CFUNCTYPE(None, ctypes.c_void_p, ctypes.c_char_p, ctypes.c_void_p)

# The callback type of wvlet_engine_create_arrow_function:
# (user_data, batch, batch_schema, out, out_schema, call), Arrow C Data Interface structs
ARROW_FUNCTION_CALLBACK = ctypes.CFUNCTYPE(
    None, ctypes.c_void_p, ctypes.c_void_p, ctypes.c_void_p, ctypes.c_void_p, ctypes.c_void_p,
    ctypes.c_void_p)

# The callback type of wvlet_engine_query_arrow: (user_data, ipc_stream, size)
ARROW_BATCH_CALLBACK = ctypes.CFUNCTYPE(
    ctypes.c_int, ctypes.c_void_p, ctypes.c_void_p, ctypes.c_int64)


def load_native_library() -> Tuple[Optional[ctypes.CDLL], Optional[str]]:
    """Returns (library, None), or (None, the reason it is unavailable).

    WVLET_LIBRARY_PATH, when set, names the library to load instead of the bundled one.
    """
    lib_path = os.environ.get("WVLET_LIBRARY_PATH")
    if not lib_path:
        key = (platform.system(), platform.machine())
        if key not in _LIB_PATHS:
            return None, f"no native library for {key[0]} {key[1]}"
        lib_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'libs', _LIB_PATHS[key])
    if not os.path.exists(lib_path):
        return None, f"{lib_path} is missing; install a platform wheel of wvlet, not the sdist"
    try:
        lib = ctypes.CDLL(lib_path)
    except OSError as e:
        return None, f"failed to load {lib_path}: {e}"

    # Returned strings are char* owned by the library; free them with wvlet_free_string
    lib.wvlet_compile_query_json.restype = ctypes.c_void_p
    lib.wvlet_compile_query_json.argtypes = [ctypes.c_char_p]
    lib.wvlet_engine_open.restype = ctypes.c_int64
    lib.wvlet_engine_open.argtypes = [ctypes.c_char_p]
    lib.wvlet_engine_query_json.restype = ctypes.c_void_p
    lib.wvlet_engine_query_json.argtypes = [ctypes.c_int64, ctypes.c_char_p]
    lib.wvlet_engine_close.restype = ctypes.c_int
    lib.wvlet_engine_close.argtypes = [ctypes.c_int64]
    lib.wvlet_free_string.restype = None
    lib.wvlet_free_string.argtypes = [ctypes.c_void_p]
    # Libraries before Arrow results lack this; Connection.query_arrow says so
    if hasattr(lib, "wvlet_engine_query_arrow"):
        lib.wvlet_engine_query_arrow.restype = ctypes.c_void_p
        lib.wvlet_engine_query_arrow.argtypes = [
            ctypes.c_int64, ctypes.c_char_p, ARROW_BATCH_CALLBACK, ctypes.c_void_p]
    # Libraries before options lack these; wvlet.engine says so
    if hasattr(lib, "wvlet_engine_open_json"):
        lib.wvlet_engine_open_json.restype = ctypes.c_void_p
        lib.wvlet_engine_open_json.argtypes = [ctypes.c_char_p]
        lib.wvlet_engine_query_json_with.restype = ctypes.c_void_p
        lib.wvlet_engine_query_json_with.argtypes = [
            ctypes.c_int64, ctypes.c_char_p, ctypes.c_char_p]
        lib.wvlet_engine_query_arrow_with.restype = ctypes.c_void_p
        lib.wvlet_engine_query_arrow_with.argtypes = [
            ctypes.c_int64, ctypes.c_char_p, ctypes.c_char_p, ARROW_BATCH_CALLBACK, ctypes.c_void_p]
        lib.wvlet_engine_cancel.restype = ctypes.c_int
        lib.wvlet_engine_cancel.argtypes = [ctypes.c_int64]
    # Libraries before user-defined functions lack these; Connection.create_function says so
    if hasattr(lib, "wvlet_engine_create_function"):
        lib.wvlet_engine_create_function.restype = ctypes.c_void_p
        lib.wvlet_engine_create_function.argtypes = [
            ctypes.c_int64, ctypes.c_char_p, FUNCTION_CALLBACK, ctypes.c_void_p]
        lib.wvlet_engine_drop_function.restype = ctypes.c_int
        lib.wvlet_engine_drop_function.argtypes = [ctypes.c_int64, ctypes.c_char_p]
        lib.wvlet_function_set_result.restype = None
        lib.wvlet_function_set_result.argtypes = [ctypes.c_void_p, ctypes.c_char_p]
        lib.wvlet_function_set_error.restype = None
        lib.wvlet_function_set_error.argtypes = [ctypes.c_void_p, ctypes.c_char_p]
    # Libraries before the Arrow C Data Interface lack this; kind="arrow" then uses JSON batches
    if hasattr(lib, "wvlet_engine_create_arrow_function"):
        lib.wvlet_engine_create_arrow_function.restype = ctypes.c_void_p
        lib.wvlet_engine_create_arrow_function.argtypes = [
            ctypes.c_int64, ctypes.c_char_p, ARROW_FUNCTION_CALLBACK, ctypes.c_void_p]
    return lib, None


native_lib, load_error = load_native_library()


def require_native_library() -> ctypes.CDLL:
    if native_lib is None:
        raise NotImplementedError(f"The wvlet native library is not available: {load_error}")
    return native_lib


def take_string(ptr: Optional[int]) -> Optional[str]:
    """Decodes a string returned by libwvlet and frees it."""
    if not ptr:
        return None
    try:
        return ctypes.string_at(ptr).decode('utf-8')
    finally:
        native_lib.wvlet_free_string(ptr)
