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

use serde_json::{json, Value};

/// A value for a `?` of a query. It is never read as query text.
///
/// Strings, numbers, booleans, and `Option`s convert with [`From`], which [`params!`](crate::params)
/// calls. The other types take their text.
#[derive(Clone, Debug, PartialEq)]
pub struct Param(Value);

impl Param {
    /// The null value.
    pub fn null() -> Param {
        Param(Value::Null)
    }

    /// A decimal, such as `"1.20"`.
    pub fn decimal(text: impl Into<String>) -> Param {
        Param::typed("decimal", text.into())
    }

    /// A date, such as `"2026-01-31"`.
    pub fn date(text: impl Into<String>) -> Param {
        Param::typed("date", text.into())
    }

    /// A time of day, such as `"10:30:00"`.
    pub fn time(text: impl Into<String>) -> Param {
        Param::typed("time", text.into())
    }

    /// A timestamp without a time zone, such as `"2026-01-31 10:30:00"`.
    pub fn timestamp(text: impl Into<String>) -> Param {
        Param::typed("timestamp", text.into())
    }

    /// A timestamp with a time zone, such as `"2026-01-31T10:30:00Z"`.
    pub fn timestamptz(text: impl Into<String>) -> Param {
        Param::typed("timestamptz", text.into())
    }

    fn typed(type_name: &str, value: String) -> Param {
        Param(json!({ "type": type_name, "value": value }))
    }

    pub(crate) fn into_json(self) -> Value {
        self.0
    }
}

macro_rules! from_json {
    ($($t:ty),*) => {
        $(impl From<$t> for Param {
            fn from(v: $t) -> Param {
                Param(v.into())
            }
        })*
    };
}

from_json!(&str, String, bool, i8, i16, i32, i64, u8, u16, u32);

impl From<&String> for Param {
    fn from(v: &String) -> Param {
        v.as_str().into()
    }
}

impl From<u64> for Param {
    fn from(v: u64) -> Param {
        i64::try_from(v).map_or_else(|_| Param::decimal(v.to_string()), Param::from)
    }
}

impl From<f64> for Param {
    fn from(v: f64) -> Param {
        // JSON has no NaN, and a reader can take 1.0 for an integer
        Param::typed("double", v.to_string())
    }
}

impl From<f32> for Param {
    fn from(v: f32) -> Param {
        f64::from(v).into()
    }
}

impl<T: Into<Param>> From<Option<T>> for Param {
    fn from(v: Option<T>) -> Param {
        v.map_or_else(Param::null, Into::into)
    }
}

/// The parameters of a query: `params!["banana", 3, None::<i64>]`.
#[macro_export]
macro_rules! params {
    ($($value:expr),* $(,)?) => {
        [$($crate::Param::from($value)),*]
    };
}
