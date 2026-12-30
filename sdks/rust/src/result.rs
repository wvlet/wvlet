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

use serde::de::value::{MapDeserializer, SeqDeserializer};
use serde::de::{DeserializeOwned, IntoDeserializer, Visitor};
use serde::{Deserialize, Deserializer};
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

    /// The rows as values of a type that derives `serde::Deserialize`, with a field per column. It
    /// is an error when two columns have the name of a field.
    pub fn rows_as<T: DeserializeOwned>(&self) -> Result<Vec<T>> {
        self.rows()
            .map(|row| {
                let names = self.columns.iter().map(|c| c.name.as_str());
                T::deserialize(MapDeserializer::new(names.zip(row.cells())))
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
        T::deserialize(Cell {
            type_name: &column.type_name,
            value,
        })
        .map_err(|e| {
            Error::Decode(format!(
                "Column {} of type {}: {e}",
                column.name, column.type_name
            ))
        })
    }

    fn cells(&self) -> impl Iterator<Item = Cell<'a>> {
        self.columns.iter().zip(self.values).map(|(c, v)| Cell {
            type_name: &c.type_name,
            value: v,
        })
    }

    /// The values as JSON, where NaN and infinity are strings.
    pub fn values(&self) -> &'a [Value] {
        self.values
    }
}

/// A value and its type. The engine writes the doubles that JSON lacks as strings, which are read
/// back in columns of doubles and of arrays of doubles.
struct Cell<'a> {
    type_name: &'a str,
    value: &'a Value,
}

impl<'a> IntoDeserializer<'a, serde_json::Error> for Cell<'a> {
    type Deserializer = Cell<'a>;

    fn into_deserializer(self) -> Cell<'a> {
        self
    }
}

impl<'de> Deserializer<'de> for Cell<'de> {
    type Error = serde_json::Error;

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> serde_json::Result<V::Value> {
        let element_type = || self.type_name.strip_prefix("array[")?.strip_suffix(']');
        match self.value {
            Value::String(s) if self.type_name == "double" => match s.parse() {
                Ok(v) => visitor.visit_f64(v),
                Err(_) => self.value.deserialize_any(visitor),
            },
            Value::Array(values) => match element_type() {
                Some(type_name) => {
                    let cells = values.iter().map(|value| Cell { type_name, value });
                    visitor.visit_seq(SeqDeserializer::new(cells))
                }
                None => self.value.deserialize_any(visitor),
            },
            _ => self.value.deserialize_any(visitor),
        }
    }

    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> serde_json::Result<V::Value> {
        match self.value {
            Value::Null => visitor.visit_none(),
            _ => visitor.visit_some(self),
        }
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> serde_json::Result<V::Value> {
        visitor.visit_newtype_struct(self)
    }

    fn deserialize_enum<V: Visitor<'de>>(
        self,
        name: &'static str,
        variants: &'static [&'static str],
        visitor: V,
    ) -> serde_json::Result<V::Value> {
        self.value.deserialize_enum(name, variants, visitor)
    }

    serde::forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string bytes byte_buf unit
        unit_struct seq tuple tuple_struct map struct identifier ignored_any
    }
}
