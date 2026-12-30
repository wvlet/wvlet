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

//! Runs `spec/bindings/cases.json`, which every language binding runs too, on one connection.
use serde_json::Value;
use wvlet::{Config, Connection, Error, Param};

fn param(value: &Value) -> Param {
    match value {
        Value::Null => Param::null(),
        Value::Bool(b) => (*b).into(),
        Value::String(s) => s.into(),
        Value::Number(n) => n
            .as_i64()
            .map_or_else(|| n.as_f64().unwrap().into(), Param::from),
        typed => {
            let text = typed["value"].as_str().unwrap();
            match typed["type"].as_str().unwrap() {
                "decimal" => Param::decimal(text),
                "date" => Param::date(text),
                "timestamp" => Param::timestamp(text),
                other => panic!("unknown type {other}"),
            }
        }
    }
}

#[test]
fn run_the_cases_of_all_bindings() {
    let file = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../spec/bindings/cases.json"
    );
    let cases: Vec<Value> = serde_json::from_str(&std::fs::read_to_string(file).unwrap()).unwrap();
    let dir = std::env::temp_dir().join(format!("wvlet-rust-cases-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    // This file is a process of its own, so no other test reads these
    std::env::set_var("WVLET_HOME", &dir);
    std::env::set_var("WVLET_HISTORY", "on");
    let db = Connection::open(Config::new().base_dir(&dir).database("mydb")).unwrap();
    let mut history: Vec<Value> = Vec::new();

    for case in &cases {
        let name = &case["name"];
        let query = case["query"].as_str().unwrap();
        let params: Vec<Param> = case["params"]
            .as_array()
            .map(|p| p.iter().map(param).collect())
            .unwrap_or_default();
        let result = match case["language"].as_str() {
            Some("sql") => db.query_sql(query, params),
            // The crate has a function per language
            Some("auto") => continue,
            _ => db.query(query, params),
        };
        let expected = &case["error"];
        history.push(serde_json::json!([query, expected["statusCode"]]));
        if expected.is_null() {
            let result = result.unwrap_or_else(|e| panic!("{name}: {e}"));
            let columns: Vec<_> = result
                .columns()
                .iter()
                .map(|c| serde_json::json!([c.name, c.type_name]))
                .collect();
            assert_eq!(Value::from(columns), case["columns"], "{name}");
            let rows: Vec<Value> = result.rows().map(|row| row.values().into()).collect();
            assert_eq!(Value::from(rows), case["rows"], "{name}");
        } else {
            let Err(Error::Query {
                status_code,
                location,
                ..
            }) = result
            else {
                panic!("{name}: {result:?}");
            };
            assert_eq!(status_code, expected["statusCode"], "{name}");
            if expected.get("line").is_some_and(Value::is_null) {
                assert!(location.is_none(), "{name}: {location:?}");
            }
            if let Some(line) = expected["line"].as_u64() {
                let at = location.unwrap_or_else(|| panic!("{name}: no location"));
                assert_eq!(
                    (u64::from(at.line), u64::from(at.column)),
                    (line, expected["column"].as_u64().unwrap()),
                    "{name}"
                );
            }
        }
    }
    drop(db);

    let reader = Connection::open(Config::new().base_dir(&dir)).unwrap();
    reader
        .query("import database 'history' as history", [])
        .unwrap();
    let recorded = reader
        .query(
            "from history.queries where query not like 'import %' order by id select query, error_code",
            [],
        )
        .unwrap();
    let recorded: Vec<(String, Option<String>)> = recorded
        .rows()
        .map(|r| (r.get("query").unwrap(), r.get("error_code").unwrap()))
        .collect();
    assert_eq!(
        serde_json::to_value(recorded).unwrap(),
        Value::from(history)
    );
    drop(reader);
    let _ = std::fs::remove_dir_all(&dir);
}
