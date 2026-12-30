#
# Copyright 2024 wvlet.org
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

"""Encodes the values of a query's ``?`` parameters as the JSON the engine reads."""

import datetime
import decimal
import operator
import uuid
from typing import Any, Iterable, List


def encode(params: Iterable[Any]) -> List[Any]:
    # These would bind characters, keys, or values in no particular order
    if isinstance(params, (str, bytes, dict, set, frozenset)):
        raise TypeError(f"params must be a list or tuple, not {type(params).__name__}")
    return [_encode(i, v) for i, v in enumerate(params, 1)]


def _typed(type_name: str, value: str) -> dict:
    return {"type": type_name, "value": value}


def _encode(index: int, v: Any) -> Any:
    # A bool or float of numpy, which isn't one of Python's
    if getattr(v, "shape", None) == () and getattr(v, "dtype", None) in ("bool", "float16", "float32"):
        v = v.item()
    if v is None or isinstance(v, (bool, str)):
        return v
    if isinstance(v, float):
        return _typed("double", float.__repr__(v))
    if isinstance(v, decimal.Decimal):
        return _typed("decimal", str(v))
    # NaT of pandas is a datetime that isn't equal to itself
    if isinstance(v, datetime.datetime) and v == v:
        return _typed("timestamp" if v.utcoffset() is None else "timestamptz", v.isoformat())
    if isinstance(v, datetime.date) and v == v:
        return _typed("date", v.isoformat())
    if isinstance(v, datetime.time) and v.tzinfo is None:
        return _typed("time", v.isoformat())
    if isinstance(v, uuid.UUID):
        return str(v)
    try:
        # Also the integers of numpy
        n = operator.index(v)
    except TypeError:
        raise TypeError(
            f"Parameter {index} can't be a {type(v).__name__}: use a str, int, float, bool, Decimal, "
            "date, datetime, time without a time zone, UUID, or None") from None
    return n if -(1 << 63) <= n < (1 << 63) else _typed("decimal", str(n))
