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
//! A test program of its own, since it changes the environment of the process.
use wvlet::{params, Config, Connection};

#[test]
fn record_queries_unless_history_is_off() {
    let home = std::env::temp_dir().join(format!("wvlet-rust-history-{}", std::process::id()));
    std::fs::create_dir_all(&home).unwrap();
    std::env::set_var("WVLET_HOME", &home);
    std::env::remove_var("WVLET_HISTORY");

    let db = Connection::open(Config::new()).unwrap();
    db.query("select ? as a", params!["secret"]).unwrap();
    drop(db);

    let db = Connection::open(Config::new().history(false)).unwrap();
    db.query("select 2 as b", params![]).unwrap();
    let import = format!(
        "import database '{}' as history",
        home.join("history").display()
    );
    db.query(&import, params![]).unwrap();
    let result = db
        .query(
            "from history.queries select query, status, client",
            params![],
        )
        .unwrap();
    let rows: Vec<Vec<String>> = result
        .rows()
        .map(|r| (0..3).map(|i| r.get_at(i).unwrap()).collect())
        .collect();
    drop(db);
    std::fs::remove_dir_all(&home).unwrap();
    assert_eq!(rows, [["select ? as a", "succeeded", "rust"]]);
}
