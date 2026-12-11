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


"""
Run Wvlet queries in-process on the Wvlet engine.

    >>> import wvlet
    >>> with wvlet.connect(base_dir="data") as conn:
    ...     conn.query("model nation = { from 'nation.parquet' }")
    ...     conn.query("from nation | agg _.count as n").rows
    [(25,)]
"""

import json
import os
import threading
import weakref
from typing import Any, Dict, List, Optional, Tuple, Union

from ._native import require_native_library, take_string


class QueryError(Exception):
    """A query failed to compile or run.

    Attributes
    ----------
    status_code : str
        The error code, such as ``SYNTAX_ERROR`` or ``TABLE_NOT_FOUND``.
    message : str
        The error message.
    line, column : int or None
        The position of a compile error in the query, when known.
    """

    def __init__(self, status_code: str, message: str,
                 line: Optional[int] = None, column: Optional[int] = None):
        self.status_code = status_code
        self.message = message
        self.line = line
        self.column = column
        # The engine's message already names the status and shows the position
        super().__init__(message)


class QueryResult:
    """The rows of a query.

    Values are ints, floats, bools, strs, and None. Decimals, dates, and
    timestamps are strs, so no precision is lost.
    """

    def __init__(self, columns: List[Tuple[str, str]], rows: List[Tuple[Any, ...]]):
        self.columns = columns
        self.rows = rows

    @property
    def column_names(self) -> List[str]:
        return [name for name, _ in self.columns]

    def to_dicts(self) -> List[Dict[str, Any]]:
        names = self.column_names
        return [dict(zip(names, row)) for row in self.rows]

    def __len__(self) -> int:
        return len(self.rows)

    def __iter__(self):
        return iter(self.rows)

    def __repr__(self) -> str:
        return f"QueryResult(columns={self.columns!r}, rows={len(self.rows)})"


class Connection:
    """One Wvlet engine session.

    Definitions such as ``model`` and ``val``, tables written by ``save to``,
    and the database chosen by ``use`` stay visible to later queries. Use one
    connection per independent session. Threads may share a connection; its
    queries run one at a time.
    """

    def __init__(self, base_dir: Union[str, "os.PathLike[str]", None] = None):
        self._lib = require_native_library()
        config = None if base_dir is None else json.dumps({"baseDir": os.fspath(base_dir)}).encode("utf-8")
        handle = self._lib.wvlet_engine_open(config)
        if handle <= 0:
            raise ValueError(f"Failed to open a Wvlet engine (base_dir={base_dir!r})")
        self._handle = handle
        self._lock = threading.Lock()
        self._finalizer = weakref.finalize(self, self._lib.wvlet_engine_close, handle)

    @property
    def closed(self) -> bool:
        return not self._finalizer.alive

    def query(self, query: str) -> QueryResult:
        """Runs Wvlet statements and returns the rows of the last query.

        Raises
        ------
        QueryError
            If the query fails to compile or run.
        """
        with self._lock:
            if self.closed:
                raise ValueError("The connection is closed")
            response = take_string(self._lib.wvlet_engine_query_json(self._handle, query.encode("utf-8")))
        if response is None:
            raise QueryError("INTERNAL_ERROR", "The engine returned no response")
        doc = json.loads(response)
        if not doc.get("success"):
            error = doc.get("error") or {}
            location = error.get("location") or {}
            raise QueryError(error.get("statusCode", "UNKNOWN"), error.get("message", response),
                             location.get("line"), location.get("column"))
        result = doc.get("result") or {}
        columns = [(c["name"], c["type"]) for c in result.get("columns", [])]
        rows = [tuple(row) for row in result.get("rows", [])]
        return QueryResult(columns, rows)

    def close(self) -> None:
        """Closes the session. Closing twice does nothing."""
        with self._lock:
            self._finalizer()

    def __enter__(self) -> "Connection":
        return self

    def __exit__(self, *exc) -> None:
        self.close()


def connect(base_dir: Union[str, "os.PathLike[str]", None] = None) -> Connection:
    """Opens a Wvlet engine session.

    Parameters
    ----------
    base_dir : str or path, optional
        The folder that relative file paths in queries resolve against.
        Defaults to the current directory.
    """
    return Connection(base_dir)
