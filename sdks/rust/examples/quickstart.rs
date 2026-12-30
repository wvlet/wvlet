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

//! `cargo run --example quickstart [database folder]`
use serde::Deserialize;
use wvlet::{params, Config, Connection};

#[derive(Debug, Deserialize)]
struct Fruit {
    id: i64,
    name: String,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let database = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "data/mydb".into());
    let db = Connection::open(Config::new().database(database))?;
    db.query(
        "from [[1, 'apple'], [2, 'banana']] as t(id, name) save to fruits",
        params![],
    )?;

    let fruits: Vec<Fruit> = db
        .query("from fruits where name = ?", params!["banana"])?
        .rows_as()?;
    for f in fruits {
        println!("{}: {}", f.id, f.name);
    }
    Ok(())
}
