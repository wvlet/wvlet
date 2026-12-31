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

//! Run [Wvlet](https://wvlet.org/) queries in your process, with tables in memory or in a database
//! folder.
//!
//! ```no_run
//! use wvlet::{params, Config, Connection};
//!
//! # fn main() -> wvlet::Result<()> {
//! let db = Connection::open(Config::new().database("data/mydb"))?;
//! db.query("from [[1, 'apple'], [2, 'banana']] as t(id, name) save to fruits", params![])?;
//!
//! let result = db.query("from fruits where name = ?", params!["banana"])?;
//! for row in &result {
//!     println!("{}: {}", row.get::<i64>("id")?, row.get::<String>("name")?);
//! }
//! # Ok(())
//! # }
//! ```
//!
//! The crate loads the native library `libwvlet` when the first connection opens: the file that
//! `WVLET_LIBRARY_PATH` names, the one next to the program, or the one in `~/.wvlet/lib`. See
//! [the guide](https://wvlet.org/wvlet/docs/bindings/rust) for how to install it.

mod library;
mod param;
mod result;

use std::fmt;
use std::path::PathBuf;

use serde::Deserialize;
use serde_json::{json, Map, Value};

use library::Library;
pub use param::Param;
pub use result::{Column, QueryResult, Row, Rows};

pub type Result<T> = std::result::Result<T, Error>;

/// Why a call failed.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Error {
    /// The engine refused or stopped a query, or couldn't open.
    #[non_exhaustive]
    Query {
        /// The error code, such as `TABLE_NOT_FOUND` or `QUERY_CANCELLED`.
        status_code: String,
        message: String,
        /// The position of a compile error in the query.
        location: Option<Location>,
    },
    /// libwvlet is missing or couldn't load.
    Library(String),
    /// A value doesn't have the type that was asked for.
    Decode(String),
}

/// A position in a query, from line 1 and column 1.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[non_exhaustive]
pub struct Location {
    pub line: u32,
    pub column: u32,
}

impl Error {
    pub(crate) fn invalid_argument(message: &str) -> Error {
        Error::Query {
            status_code: "INVALID_ARGUMENT".into(),
            message: message.into(),
            location: None,
        }
    }

    /// The error code of [`Error::Query`].
    pub fn status_code(&self) -> Option<&str> {
        match self {
            Error::Query { status_code, .. } => Some(status_code),
            _ => None,
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            // The engine's message already shows the position
            Error::Query { message, .. } | Error::Library(message) | Error::Decode(message) => {
                f.write_str(message)
            }
        }
    }
}

impl std::error::Error for Error {}

/// The options of [`Connection::open`].
#[derive(Clone, Debug, Default)]
pub struct Config {
    base_dir: Option<PathBuf>,
    database: Option<PathBuf>,
    profile: Option<String>,
    no_history: bool,
}

impl Config {
    pub fn new() -> Config {
        Config::default()
    }

    /// The folder that relative paths resolve against. Default: the current folder.
    pub fn base_dir(mut self, path: impl Into<PathBuf>) -> Config {
        self.base_dir = Some(path.into());
        self
    }

    /// The database that keeps the tables: a folder, or an `s3://`, `gs://`, or `az://` URI. It is
    /// created if missing. Without it, tables live in memory.
    pub fn database(mut self, path: impl Into<PathBuf>) -> Config {
        self.database = Some(path.into());
        self
    }

    /// The name of a profile in `~/.wvlet/profiles.json`, whose connectors queries can reach.
    pub fn profile(mut self, name: impl Into<String>) -> Config {
        self.profile = Some(name.into());
        self
    }

    /// Whether queries are recorded in the query history, `~/.wvlet/history`. Default: `true`.
    pub fn history(mut self, history: bool) -> Config {
        self.no_history = !history;
        self
    }

    fn to_json(&self) -> Result<String> {
        let mut options = Map::new();
        for (name, path) in [("baseDir", &self.base_dir), ("database", &self.database)] {
            if let Some(path) = path {
                let text = path.to_str().ok_or_else(|| {
                    Error::invalid_argument(&format!("{name} is not UTF-8: {path:?}"))
                })?;
                options.insert(name.into(), text.into());
            }
        }
        if let Some(profile) = &self.profile {
            options.insert("profile".into(), profile.as_str().into());
        }
        options.insert("history".into(), (!self.no_history).into());
        options.insert("client".into(), "rust".into());
        Ok(Value::Object(options).to_string())
    }
}

/// One engine session, which closes when it is dropped.
///
/// Definitions such as `model`, tables that `save to` writes, and the database that `use` chooses
/// stay visible to later queries. Threads can share a connection; its queries run one at a time.
/// Open a connection per thread to run queries in parallel.
pub struct Connection {
    library: &'static Library,
    engine: i64,
}

impl Connection {
    pub fn open(config: Config) -> Result<Connection> {
        let config = config.to_json()?;
        let library = Library::get()?;
        let response = Response::parse(&library.open(&config)?)?;
        let engine = response
            .engine
            .ok_or_else(|| Error::Library("libwvlet returned no engine".into()))?;
        Ok(Connection { library, engine })
    }

    /// Runs Wvlet statements and returns the rows of the last query.
    ///
    /// `params` are the values of the `?` in the text, in order: `params!["banana", 3]`, or
    /// `params![]` for none.
    pub fn query(
        &self,
        text: &str,
        params: impl IntoIterator<Item = Param>,
    ) -> Result<QueryResult> {
        self.run(text, params, "wvlet")
    }

    /// Runs SQL as [`query`](Connection::query) runs Wvlet.
    pub fn query_sql(
        &self,
        text: &str,
        params: impl IntoIterator<Item = Param>,
    ) -> Result<QueryResult> {
        self.run(text, params, "sql")
    }

    /// Stops the query that another thread runs on this connection. It fails with the status code
    /// `QUERY_CANCELLED`, and the connection stays usable. Does nothing when no query runs.
    pub fn cancel(&self) {
        self.library.cancel(self.engine);
    }

    fn run(
        &self,
        text: &str,
        params: impl IntoIterator<Item = Param>,
        language: &str,
    ) -> Result<QueryResult> {
        let params: Vec<Value> = params.into_iter().map(Param::into_json).collect();
        let options = json!({ "params": params, "language": language }).to_string();
        let response = Response::parse(&self.library.query(self.engine, text, &options)?)?;
        Ok(response.result.unwrap_or_default())
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.library.close(self.engine);
    }
}

impl fmt::Debug for Connection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Connection")
            .field("engine", &self.engine)
            .finish()
    }
}

#[derive(Deserialize)]
struct Response {
    success: bool,
    engine: Option<i64>,
    result: Option<QueryResult>,
    error: Option<ResponseError>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ResponseError {
    status_code: String,
    message: String,
    location: Option<Location>,
}

impl Response {
    fn parse(json: &str) -> Result<Response> {
        let response: Response = serde_json::from_str(json)
            .map_err(|e| Error::Library(format!("libwvlet returned an unknown response: {e}")))?;
        match response.error {
            Some(e) => Err(Error::Query {
                status_code: e.status_code,
                message: e.message,
                location: e.location,
            }),
            None if !response.success => Err(Error::Library(format!(
                "libwvlet returned an unknown response: {json}"
            ))),
            None => Ok(response),
        }
    }
}
