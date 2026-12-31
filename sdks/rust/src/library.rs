// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Finds and loads libwvlet.

use std::ffi::{c_char, c_int, CStr, CString};
use std::path::PathBuf;
use std::sync::{Mutex, OnceLock};

use crate::{Error, Result};

pub(crate) struct Library {
    open: unsafe extern "C" fn(*const c_char) -> *mut c_char,
    query: unsafe extern "C" fn(i64, *const c_char, *const c_char) -> *mut c_char,
    cancel: unsafe extern "C" fn(i64) -> c_int,
    close: unsafe extern "C" fn(i64) -> c_int,
    free: unsafe extern "C" fn(*mut c_char),
}

#[cfg(target_os = "windows")]
const FILE_NAME: &str = "wvlet.dll";
#[cfg(target_os = "macos")]
const FILE_NAME: &str = "libwvlet.dylib";
#[cfg(not(any(target_os = "windows", target_os = "macos")))]
const FILE_NAME: &str = "libwvlet.so";

impl Library {
    /// The library of this process, loaded on the first call. A failure isn't kept, so that a
    /// program can install the library and try again.
    pub(crate) fn get() -> Result<&'static Library> {
        static LIBRARY: OnceLock<Library> = OnceLock::new();
        static LOADING: Mutex<()> = Mutex::new(());
        if let Some(library) = LIBRARY.get() {
            return Ok(library);
        }
        let _guard = LOADING.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(library) = LIBRARY.get() {
            return Ok(library);
        }
        let library = Library::load().map_err(Error::Library)?;
        Ok(LIBRARY.get_or_init(|| library))
    }

    fn load() -> std::result::Result<Library, String> {
        let path = find()?;
        let error = |e: libloading::Error| format!("failed to load {}: {e}", path.display());
        // SAFETY: loading libwvlet runs only its own initializers. It is never unloaded, since its
        // runtime keeps threads
        let lib: &'static libloading::Library =
            Box::leak(Box::new(unsafe { open(&path) }.map_err(error)?));
        macro_rules! symbol {
            ($name:literal) => {
                // SAFETY: the signatures are those of wvlet.h
                *unsafe { lib.get($name) }.map_err(|_| {
                    format!(
                        "{} is older than this crate: install a newer libwvlet",
                        path.display()
                    )
                })?
            };
        }
        Ok(Library {
            open: symbol!(b"wvlet_engine_open_json\0"),
            query: symbol!(b"wvlet_engine_query_json_with\0"),
            cancel: symbol!(b"wvlet_engine_cancel\0"),
            close: symbol!(b"wvlet_engine_close\0"),
            free: symbol!(b"wvlet_free_string\0"),
        })
    }

    pub(crate) fn open(&self, config: &str) -> Result<String> {
        let config = c_string(config)?;
        // SAFETY: the argument is a NUL-terminated string that outlives the call
        self.take(unsafe { (self.open)(config.as_ptr()) })
    }

    pub(crate) fn query(&self, engine: i64, text: &str, options: &str) -> Result<String> {
        let (text, options) = (c_string(text)?, c_string(options)?);
        // SAFETY: as in `open`. The library refuses an unknown handle
        self.take(unsafe { (self.query)(engine, text.as_ptr(), options.as_ptr()) })
    }

    pub(crate) fn cancel(&self, engine: i64) {
        // SAFETY: any thread may call it, and it ignores an unknown handle
        unsafe { (self.cancel)(engine) };
    }

    pub(crate) fn close(&self, engine: i64) {
        // SAFETY: as in `cancel`
        unsafe { (self.close)(engine) };
    }

    /// Copies a string that the library returned, and frees it.
    fn take(&self, s: *mut c_char) -> Result<String> {
        if s.is_null() {
            return Err(Error::Library("libwvlet returned no response".into()));
        }
        // SAFETY: the library returns NUL-terminated strings, which it frees only here
        unsafe {
            let text = CStr::from_ptr(s).to_string_lossy().into_owned();
            (self.free)(s);
            Ok(text)
        }
    }
}

fn c_string(s: &str) -> Result<CString> {
    CString::new(s).map_err(|_| Error::invalid_argument("The text has a NUL character"))
}

#[cfg(not(windows))]
unsafe fn open(
    path: &std::path::Path,
) -> std::result::Result<libloading::Library, libloading::Error> {
    libloading::Library::new(path)
}

/// The DLLs that wvlet.dll needs are in its folder.
#[cfg(windows)]
unsafe fn open(
    path: &std::path::Path,
) -> std::result::Result<libloading::Library, libloading::Error> {
    use libloading::os::windows::{Library, LOAD_WITH_ALTERED_SEARCH_PATH};
    Library::load_with_flags(path, LOAD_WITH_ALTERED_SEARCH_PATH).map(Into::into)
}

fn find() -> std::result::Result<PathBuf, String> {
    if let Some(path) = std::env::var_os("WVLET_LIBRARY_PATH").filter(|p| !p.is_empty()) {
        // A bare file name would be searched in the system's library folders
        let folder = std::env::current_dir().map_err(|e| e.to_string())?;
        return Ok(folder.join(path));
    }
    let beside_program = std::env::current_exe()
        .ok()
        .and_then(|p| Some(p.parent()?.join(FILE_NAME)));
    let wvlet_home = std::env::var_os("WVLET_HOME")
        .filter(|p| !p.is_empty())
        .map(PathBuf::from)
        .or_else(|| {
            let home = std::env::var_os(if cfg!(windows) { "USERPROFILE" } else { "HOME" })?;
            Some(PathBuf::from(home).join(".wvlet"))
        });
    let candidates: Vec<PathBuf> = beside_program
        .into_iter()
        .chain(wvlet_home.map(|h| h.join("lib").join(FILE_NAME)))
        .collect();
    candidates
        .iter()
        .find(|p| p.exists())
        .cloned()
        .ok_or_else(|| {
            let places: Vec<String> = candidates.iter().map(|p| p.display().to_string()).collect();
            format!(
                "libwvlet is not at {}: install it (https://wvlet.org/wvlet/docs/bindings/rust), or set \
             WVLET_LIBRARY_PATH to its file",
                places.join(" or ")
            )
        })
}
