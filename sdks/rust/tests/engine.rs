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

//! Runs against the libwvlet that `WVLET_LIBRARY_PATH` names (`make -C wvc-lib rust-sdk`).
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use serde::Deserialize;
use wvlet::{params, Config, Connection, Error, Param};

fn memory() -> Connection {
    Connection::open(Config::new()).unwrap()
}

/// A new folder, which is deleted at the end of the test.
struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> TempDir {
        let dir = std::env::temp_dir().join(format!("wvlet-rust-{name}-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        TempDir(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn keep_tables_in_a_database() {
    let dir = TempDir::new("database");
    let config = || Config::new().base_dir(&dir.0).database("data/mydb");
    let db = Connection::open(config()).unwrap();
    db.query(
        "from [[1, 'apple'], [2, 'banana']] as t(id, name) save to fruits",
        params![],
    )
    .unwrap();
    drop(db);
    assert!(dir.0.join("data/mydb").is_dir());

    let db = Connection::open(config()).unwrap();
    let result = db
        .query("from fruits where name = ?", params!["banana"])
        .unwrap();
    let row = result.rows().next().unwrap();
    assert_eq!((result.len(), row.get::<i64>("id").unwrap()), (1, 2));
}

#[test]
fn read_rows_as_a_struct() {
    #[derive(Debug, PartialEq, Deserialize)]
    struct Item {
        id: i64,
        name: Option<String>,
        price: f64,
        day: String,
    }
    let result = memory()
        .query(
            "from [[1, 'apple', 1.5::double], [2, null, 2.0::double]] as t(id, name, price) \
             select id, name, price, '2026-01-31'::date as day",
            params![],
        )
        .unwrap();
    let day = || "2026-01-31".to_string();
    assert_eq!(
        result.rows_as::<Item>().unwrap(),
        [
            Item {
                id: 1,
                name: Some("apple".into()),
                price: 1.5,
                day: day()
            },
            Item {
                id: 2,
                name: None,
                price: 2.0,
                day: day()
            },
        ]
    );
    assert_eq!(result.columns()[3].type_name, "date");
}

#[test]
fn read_repeated_columns_by_position() {
    #[derive(Debug, Deserialize)]
    struct Id {
        #[allow(dead_code)]
        id: i64,
    }
    let result = memory()
        .query_sql("SELECT 1 AS id, 2 AS id", params![])
        .unwrap();
    assert_eq!(result.rows().next().unwrap().get_at::<i64>(1).unwrap(), 2);
    let e = result.rows_as::<Id>().unwrap_err();
    assert!(e.to_string().contains("duplicate field `id`"), "{e}");
}

#[test]
fn keep_every_digit_of_a_double() {
    let db = memory();
    for v in [0.1 + 0.2, 5e-324, f64::MAX, 122.41629403378658, 1.0 / 3.0] {
        let result = db.query("select ? as v", params![v]).unwrap();
        assert_eq!(result.rows().next().unwrap().get::<f64>("v").unwrap(), v);
    }
}

#[test]
fn read_nan_and_infinity() {
    #[derive(Deserialize)]
    struct Values {
        a: f64,
        b: Option<f64>,
        c: String,
        d: Vec<Option<f64>>,
    }
    let text = "select 'NaN'::double as a, '-Infinity'::double as b, 'NaN' as c, \
                ['Infinity'::double, 1.5, null] as d";
    let result = memory().query(text, params![]).unwrap();
    let row = result.rows().next().unwrap();
    assert!(row.get::<f64>("a").unwrap().is_nan());
    assert_eq!(
        row.get::<Option<f64>>("b").unwrap(),
        Some(f64::NEG_INFINITY)
    );
    let v = &result.rows_as::<Values>().unwrap()[0];
    assert!(v.a.is_nan());
    assert_eq!((v.b, v.c.as_str()), (Some(f64::NEG_INFINITY), "NaN"));
    assert_eq!(v.d, [Some(f64::INFINITY), Some(1.5), None]);
}

#[test]
fn say_what_is_wrong_with_a_read() {
    let result = memory()
        .query("select 'x' as a, null as b", params![])
        .unwrap();
    let row = result.rows().next().unwrap();
    let message = |e: Error| e.to_string();
    assert!(message(row.get::<i64>("a").unwrap_err()).starts_with("Column a of type string"));
    assert!(message(row.get::<String>("c").unwrap_err()).contains("the columns are a, b"));
    assert!(message(row.get_at::<String>(2).unwrap_err()).contains("2 columns"));
    assert_eq!(row.get::<Option<String>>("b").unwrap(), None);
}

#[test]
fn bind_values_by_type() {
    let db = memory();
    let one = |p: Param| {
        let r = db.query("select ? as v", [p]).unwrap();
        (
            r.columns()[0].type_name.clone(),
            r.rows().next().unwrap().values()[0].to_string(),
        )
    };
    let is = |t: &str, v: &str| (t.to_string(), v.to_string());
    assert_eq!(
        one("x' or true -- ?".into()),
        is("string", "\"x' or true -- ?\"")
    );
    assert_eq!(one(3.into()), is("int", "3"));
    assert_eq!(
        one(9007199254740993_i64.into()),
        is("long", "9007199254740993")
    );
    assert_eq!(
        one(u64::MAX.into()),
        is("decimal[20,0]", "\"18446744073709551615\"")
    );
    assert_eq!(one(1.0.into()), is("double", "1.0"));
    assert_eq!(one(1e300.into()), is("double", "1e+300"));
    assert_eq!(one(true.into()), is("boolean", "true"));
    assert_eq!(one(None::<i64>.into()).1, "null");
    assert_eq!(one(Param::decimal("1.20")), is("decimal[3,2]", "\"1.20\""));
    assert_eq!(one(Param::date("2026-01-31")), is("date", "\"2026-01-31\""));
    assert!(one(Param::timestamp("2026-01-31 10:30:00"))
        .1
        .starts_with("\"2026-01-31 10:30:00"));
    assert!(one(Param::timestamptz("2026-01-31T10:30:00Z"))
        .1
        .starts_with("\"2026-01-31"));
    assert!(one(Param::time("10:30:00")).1.starts_with("\"10:30:00"));
}

#[test]
fn run_sql() {
    let result = memory()
        .query_sql("SELECT ? AS v WHERE 1 = 1", params![3])
        .unwrap();
    assert_eq!(result.rows().next().unwrap().get::<i64>("v").unwrap(), 3);
}

#[test]
fn report_errors() {
    let db = memory();
    let code = |text: &str, params: Vec<Param>| {
        db.query(text, params)
            .unwrap_err()
            .status_code()
            .map(String::from)
    };
    assert_eq!(
        code("from no_such_table", vec![]).as_deref(),
        Some("TABLE_NOT_FOUND")
    );
    assert_eq!(
        code("select 1 as a", vec![1.into()]).as_deref(),
        Some("INVALID_ARGUMENT")
    );
    assert_eq!(
        code("select ? as a", vec![f64::NAN.into()]).as_deref(),
        Some("INVALID_ARGUMENT")
    );
    assert_eq!(
        code("select 'a\0' as a", vec![]).as_deref(),
        Some("INVALID_ARGUMENT")
    );
    match db.query("select 1 as a\nselect (", params![]).unwrap_err() {
        Error::Query {
            status_code,
            location: Some(location),
            ..
        } => {
            assert_eq!((status_code.as_str(), location.line), ("SYNTAX_ERROR", 2))
        }
        e => panic!("{e:?}"),
    }
    // The connection still works
    assert_eq!(db.query("select 1 as a", params![]).unwrap().len(), 1);
    let e = Connection::open(Config::new().profile("no such profile")).unwrap_err();
    assert!(e.to_string().contains("no such profile"), "{e}");
}

#[test]
fn cancel_from_another_thread() {
    let db = memory();
    db.cancel(); // nothing runs
    let numbers: Vec<String> = (0..1000).map(|i| format!("[{i}]")).collect();
    let numbers = numbers.join(",");
    // Runs for minutes unless it is stopped
    let long_query = format!(
        "from [{numbers}] as a(x) cross join [{numbers}] as b(y) cross join [{numbers}] as c(z) \
         cross join [{numbers}] as d(w) agg (x * y + z * w).sum as s"
    );
    let done = AtomicBool::new(false);
    let result = std::thread::scope(|s| {
        s.spawn(|| {
            while !done.load(Ordering::Relaxed) {
                std::thread::sleep(Duration::from_millis(100));
                db.cancel();
            }
        });
        let result = db.query(&long_query, params![]);
        done.store(true, Ordering::Relaxed);
        result
    });
    assert_eq!(result.unwrap_err().status_code(), Some("QUERY_CANCELLED"));
    assert_eq!(db.query("select 1 as a", params![]).unwrap().len(), 1);
}

#[test]
fn share_a_connection_between_threads() {
    let db = memory();
    db.query("model m = { from [[1], [2]] as t(a) }", params![])
        .unwrap();
    std::thread::scope(|s| {
        for _ in 0..4 {
            s.spawn(|| assert_eq!(db.query("from m", params![]).unwrap().len(), 2));
        }
    });
}
