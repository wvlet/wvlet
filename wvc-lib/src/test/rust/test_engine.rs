// Runs a query through libwvlet's engine API. Run from wvc-lib/ (make rust-engine).
use std::ffi::{CStr, CString};
use std::os::raw::{c_char, c_int};
use std::process::exit;

extern "C" {
    fn wvlet_engine_open(config_json: *const c_char) -> i64;
    fn wvlet_engine_register_table(engine: i64, name: *const c_char, path: *const c_char) -> *mut c_char;
    fn wvlet_engine_query_json(engine: i64, query: *const c_char) -> *mut c_char;
    fn wvlet_engine_close(engine: i64) -> c_int;
    fn wvlet_free_string(s: *mut c_char);
}

/// Copies a string returned by libwvlet and releases it
fn take(s: *mut c_char) -> String {
    let text = unsafe { CStr::from_ptr(s) }.to_string_lossy().into_owned();
    unsafe { wvlet_free_string(s) };
    text
}

fn main() {
    let config = CString::new(r#"{"baseDir":"../spec/tpch/data"}"#).unwrap();
    let engine = unsafe { wvlet_engine_open(config.as_ptr()) };
    if engine <= 0 {
        println!("FAILED: open an engine");
        exit(1);
    }
    let name = CString::new("nation").unwrap();
    let path = CString::new("nation.parquet").unwrap();
    take(unsafe { wvlet_engine_register_table(engine, name.as_ptr(), path.as_ptr()) });
    let query = CString::new("from nation | agg _.count as n").unwrap();
    let json = take(unsafe { wvlet_engine_query_json(engine, query.as_ptr()) });
    unsafe { wvlet_engine_close(engine) };
    println!("{}", json);
    if !json.contains(r#""success":true"#) || !json.contains("[[25]]") {
        println!("FAILED: query a registered table");
        exit(1);
    }
    println!("Rust engine check passed");
}
