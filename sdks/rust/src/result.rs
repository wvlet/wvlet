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

use serde::de::value::MapDeserializer;
use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json::Value;

use crate::{Error, Result};

/// A column of a [`QueryResult`].
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[non_exhaustive]
pub struct Column {
    pub name: String,
    /// The Wvlet type, such as `long` or `decimal[15,2]`.
    #[serde(rename = "type")]
    pub type_name: String,
}

/// The rows of a query.
#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct QueryResult {
    #[serde(default)]
    columns: Vec<Column>,
    #[serde(default)]
    rows: Vec<Vec<Value>>,
}

impl QueryResult {
    pub fn columns(&self) -> &[Column] {
        &self.columns
    }

    /// The number of rows.
    pub fn len(&self) -> usize {
        self.rows.len()
    }

    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    pub fn rows(&self) -> Rows<'_> {
        Rows {
            columns: &self.columns,
            values: self.rows.iter(),
        }
    }

    /// The rows as values of a type that derives `serde::Deserialize`, with a field per column. It is an error when two columns have the name of a field.
    pub fn rows_as<T: DeserializeOwned>(&self) -> Result<Vec<T>> {
        self.rows()
            .map(|row| {
                let names = self.columns.iter().map(|c| c.name.as_str());
                T::deserialize(MapDeserializer::new(names.zip(row.values)))
                    .map_err(|e: serde_json::Error| Error::Decode(e.to_string()))
            })
            .collect()
    }
}

impl<'a> IntoIterator for &'a QueryResult {
    type Item = Row<'a>;
    type IntoIter = Rows<'a>;

    fn into_iter(self) -> Rows<'a> {
        self.rows()
    }
}

/// An iterator over the rows of a [`QueryResult`].
#[derive(Clone, Debug)]
pub struct Rows<'a> {
    columns: &'a [Column],
    values: std::slice::Iter<'a, Vec<Value>>,
}

impl<'a> Iterator for Rows<'a> {
    type Item = Row<'a>;

    fn next(&mut self) -> Option<Row<'a>> {
        self.values.next().map(|values| Row {
            columns: self.columns,
            values,
        })
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.values.size_hint()
    }
}

impl ExactSizeIterator for Rows<'_> {}

/// A row of a [`QueryResult`].
#[derive(Clone, Copy, Debug)]
pub struct Row<'a> {
    columns: &'a [Column],
    values: &'a [Value],
}

impl<'a> Row<'a> {
    /// The value of a column, by name.
    ///
    /// Read a column that can be null as an `Option`. Decimals, dates, and timestamps are
    /// `String`s, so that no digit is lost.
    pub fn get<T: DeserializeOwned>(&self, column: &str) -> Result<T> {
        let index = self
            .columns
            .iter()
            .position(|c| c.name == column)
            .ok_or_else(|| {
                let names: Vec<&str> = self.columns.iter().map(|c| c.name.as_str()).collect();
                Error::Decode(format!(
                    "No column {column}: the columns are {}",
                    names.join(", ")
                ))
            })?;
        self.get_at(index)
    }

    /// The value of a column, by its position from 0.
    pub fn get_at<T: DeserializeOwned>(&self, index: usize) -> Result<T> {
        let (Some(column), Some(value)) = (self.columns.get(index), self.values.get(index)) else {
            return Err(Error::Decode(format!(
                "No column at {index}: the row has {} columns",
                self.columns.len()
            )));
        };
        T::deserialize(value).map_err(|e| {
            Error::Decode(format!(
                "Column {} of type {}: {e}",
                column.name, column.type_name
            ))
        })
    }

    /// The values as JSON.
    pub fn values(&self) -> &'a [Value] {
        self.values
    }
}
