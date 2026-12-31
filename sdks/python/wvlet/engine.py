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
    >>> with wvlet.connect(database="data/mydb") as conn:
    ...     conn.query("from [[1, 'apple'], [2, 'banana']] as t(id, name) save to fruits")
    ...     conn.query("from fruits where name = ?", ["banana"]).rows
    [(2, 'banana')]
"""

import contextlib
import ctypes
import json
import os
import threading
import weakref
from typing import TYPE_CHECKING, Any, Callable, Dict, List, Optional, Sequence, Tuple, Union

from . import functions as _udf
from . import params as _params
from ._native import ARROW_BATCH_CALLBACK, require_native_library, take_string

if TYPE_CHECKING:
    import pyarrow

_Path = Union[str, "os.PathLike[str]", None]


class QueryError(Exception):
    """A query failed to compile or run, or an engine failed to open.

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

    def __init__(self, base_dir: _Path = None, *, database: _Path = None,
                 profile: Optional[str] = None, history: bool = True):
        self._lib = require_native_library()
        base_dir = None if base_dir is None else os.fspath(base_dir)
        if self._has_options():
            config = _json_options(
                baseDir=base_dir, database=None if database is None else os.fspath(database),
                profile=profile, history=history, client="python")
            handle = _check(take_string(self._lib.wvlet_engine_open_json(config)))["engine"]
        else:
            if database is not None or profile is not None:
                raise _needs_newer_library("database or profile")
            handle = self._lib.wvlet_engine_open(_json_options(baseDir=base_dir))
            if handle <= 0:
                raise QueryError("INTERNAL_ERROR",
                                 f"Failed to open a Wvlet engine (base_dir={base_dir!r})")
        self._handle = handle
        self._lock = threading.Lock()
        # The C callbacks of registered functions; the engine calls them until it is closed
        self._functions: Dict[str, Any] = {}
        self._finalizer = weakref.finalize(self, self._lib.wvlet_engine_close, handle)

    @property
    def closed(self) -> bool:
        return not self._finalizer.alive

    def _has_options(self) -> bool:
        return hasattr(self._lib, "wvlet_engine_open_json")

    def query(self, query: str, params: Optional[Sequence[Any]] = None, *,
              language: Optional[str] = None) -> QueryResult:
        """Runs Wvlet statements and returns the rows of the last query.

        Parameters
        ----------
        query : str
            The statements, with a ``?`` for each parameter.
        params : list or tuple, optional
            The values of the ``?``, in order. They are never read as query
            text. Values are str, int, float, bool, Decimal, date, datetime,
            time, UUID, and None.
        language : str, optional
            ``"wvlet"`` (the default), ``"sql"``, or ``"auto"``.

        Raises
        ------
        QueryError
            If the query fails to compile or run.
        KeyboardInterrupt
            On Ctrl-C, once the engine has stopped the query.
        """
        text = _c_text(query)
        options = self._query_options(params, language)
        with self._locked():
            if options is None:
                response = self._run(lambda: self._lib.wvlet_engine_query_json(self._handle, text))
            else:
                response = self._run(
                    lambda: self._lib.wvlet_engine_query_json_with(self._handle, text, options))
        result = _check(response).get("result") or {}
        columns = [(c["name"], c["type"]) for c in result.get("columns", [])]
        rows = result.get("rows", [])
        decoders = [_decoder(type_name) for _, type_name in columns]
        if any(decoders):
            rows = [[d(v) if d else v for d, v in zip(decoders, row)] for row in rows]
        rows = [tuple(row) for row in rows]
        return QueryResult(columns, rows)

    def query_arrow(self, query: str, params: Optional[Sequence[Any]] = None, *,
                    language: Optional[str] = None) -> "pyarrow.Table":
        """Runs Wvlet statements and returns the rows of the last query as a ``pyarrow.Table``.

        Decimals, dates, and timestamps keep their types, and rows don't
        become Python objects, so this suits large results and pandas or Polars. Times are
        strings, and lists, maps, and structs are JSON text. Needs ``pyarrow``
        (``pip install wvlet[arrow]``). Takes the parameters of :meth:`query`.

        Raises
        ------
        QueryError
            If the query fails to compile or run.
        """
        pa = _udf._arrow("query_arrow")
        import pyarrow.ipc
        if not hasattr(self._lib, "wvlet_engine_query_arrow"):
            raise NotImplementedError("This wvlet native library has no Arrow results; upgrade wvlet")
        tables = []
        errors = []

        def on_batch(_user_data, data, size):
            try:
                with pyarrow.ipc.open_stream(ctypes.string_at(data, size)) as reader:
                    tables.append(reader.read_all())
                return 0
            except BaseException as e:
                errors.append(e)
                return 1

        callback = ARROW_BATCH_CALLBACK(on_batch)
        text = _c_text(query)
        options = self._query_options(params, language)
        with self._locked():
            if options is None:
                response = self._run(lambda: self._lib.wvlet_engine_query_arrow(
                    self._handle, text, callback, None))
            else:
                response = self._run(lambda: self._lib.wvlet_engine_query_arrow_with(
                    self._handle, text, options, callback, None))
        if errors:
            raise errors[0]
        _check(response)
        return pa.concat_tables(tables)

    def cancel(self) -> None:
        """Stops the query that another thread runs on this connection.

        That query raises :class:`QueryError` with the status ``QUERY_CANCELLED``,
        and the connection stays usable. Does nothing when no query runs.
        """
        if not self._has_options():
            raise _needs_newer_library("cancel")
        self._lib.wvlet_engine_cancel(self._handle)

    def _query_options(self, params: Optional[Sequence[Any]],
                       language: Optional[str]) -> Optional[bytes]:
        options = _json_options(params=None if params is None else _params.encode(params),
                                language=language)
        if options is not None and not self._has_options():
            raise _needs_newer_library("params or language")
        return options

    def _run(self, call: Callable[[], Optional[int]]) -> Optional[str]:
        """Calls the engine so that Ctrl-C, or another signal handler that raises, stops the query."""
        # Python runs signal handlers on the main thread, and not during a call into the library
        if threading.current_thread() is not threading.main_thread() or not self._has_options():
            return take_string(call())
        response: List[Optional[str]] = []
        errors: List[BaseException] = []
        done = threading.Event()
        # Taken by the thread that starts the query, or by this one to give it up
        claim = threading.Lock()

        def run():
            if not claim.acquire(blocking=False):
                return
            try:
                response.append(take_string(call()))
            except BaseException as e:
                errors.append(e)
            finally:
                done.set()

        thread = threading.Thread(target=run, name="wvlet-query", daemon=True)
        interrupt: Optional[BaseException] = None
        try:
            thread.start()
            _wait(done)
        except BaseException as e:
            if claim.acquire(blocking=False):
                # Python starts no more threads while it exits
                if type(e) is RuntimeError and "can't start new thread" in str(e):
                    return take_string(call())
                raise
            interrupt = e
        while interrupt is not None and not done.is_set():
            try:
                # Repeated, since a cancel before the query starts does nothing
                self._lib.wvlet_engine_cancel(self._handle)
                done.wait(0.05)
            except BaseException as e:
                interrupt = e
        if interrupt is not None:
            raise interrupt
        if errors:
            raise errors[0]
        return response[0]

    def create_function(self, name: str, fn: Callable, args=None, returns=None, *,
                        kind: Optional[str] = None, deterministic: Optional[bool] = None) -> None:
        """Registers a Python function that later queries call as ``name(args)``.

        Parameters
        ----------
        name : str
            The name queries call the function by. A function of the same name
            is replaced; names of built-in functions are rejected.
        fn : callable
            The function. With ``kind="row"`` (the default) it takes one row's
            arguments and returns its value; with ``kind="arrow"`` it takes one
            ``pyarrow`` array per argument and returns an array (or a list) of
            one value per row. Arrow batches cross into the engine through the
            Arrow C Data Interface, without copying them to Python objects.
        args : optional
            The parameter types, such as ``["string"]``, ``[str]``, or
            ``"text: string"``. Defaults to the parameter annotations.
        returns : str or type, optional
            The result type, such as ``"double"``. Defaults to the return
            annotation.
        kind : str, optional
            ``"row"`` or ``"arrow"``.
        deterministic : bool, optional
            Whether equal arguments always give equal results (default False).

        Arguments arrive as ints, floats, bools, strs, ``datetime.date``, and
        ``datetime.datetime``, and None for NULL. The function runs on the
        engine's threads while a query runs; it must not call this connection.
        An exception fails the query with ``UDF_ERROR``. Settings of
        :func:`wvlet.udf` are used where an argument is not given.
        """
        spec, compute, arrow = _udf.scalar_spec(name, fn, args, returns, kind, deterministic)
        self._register(spec, compute, arrow)

    def create_table_function(self, name: str, target: Any, args=None, returns=None, *,
                              kind: Optional[str] = None,
                              deterministic: Optional[bool] = None) -> None:
        """Registers a table function that queries call with ``apply name(args)``.

        Each output row carries the columns of the input row it came from,
        then the function's columns.

        Parameters
        ----------
        name : str
            The name queries call the function by.
        target : class or callable
            A class whose ``eval`` method takes one row's arguments and yields
            its output rows (a new instance serves each batch), or a function
            that does the same. A row is a tuple of one value per column, a
            dict keyed by column name, or a single value for one column.
        args : optional
            The parameter types, as for :meth:`create_function`.
        returns : str or list
            The columns, such as ``"token: string, pos: int"``.
        kind : str, optional
            ``"row"`` (the default) calls ``eval`` once per input row;
            ``"arrow"`` calls it once per batch with one ``pyarrow`` array per
            argument, and it returns a ``pyarrow`` Table, RecordBatch, or dict
            of columns: an ``_input`` column holding the input row (0-based,
            ascending) of each output row, then the declared columns.
        deterministic : bool, optional
            Whether equal arguments always give equal rows (default False).
        """
        spec, compute, arrow = _udf.table_spec(name, target, args, returns, kind, deterministic)
        self._register(spec, compute, arrow)

    def drop_function(self, name: str) -> None:
        """Removes a function registered on this connection. Unknown names are ignored."""
        text = _c_text(name)
        with self._locked():
            self._lib.wvlet_engine_drop_function(self._handle, text)
            self._functions.pop(name, None)

    def _register(self, spec: Dict[str, Any], compute: Callable,
                  arrow: Optional[Callable] = None) -> None:
        if not hasattr(self._lib, "wvlet_engine_create_function"):
            raise NotImplementedError("This wvlet native library has no user-defined functions; "
                                      "install a newer wvlet")
        spec_json = json.dumps(spec).encode("utf-8")
        if (arrow is not None and _udf.use_arrow_c_data
                and hasattr(self._lib, "wvlet_engine_create_arrow_function")):
            callback = _udf.arrow_callback(self._lib, self._handle, arrow)
            create = self._lib.wvlet_engine_create_arrow_function
        else:
            callback = _udf.callback(self._lib, self._handle, compute)
            create = self._lib.wvlet_engine_create_function
        with self._locked():
            response = take_string(create(self._handle, spec_json, callback, None))
            _check(response)
            self._functions[spec["name"]] = callback

    @contextlib.contextmanager
    def _locked(self):
        # A function runs while a query holds the lock, so waiting for it would hang
        if _udf.in_function(self._handle):
            raise RuntimeError("A user-defined function can't use the connection that calls it")
        with self._lock:
            if self.closed:
                raise ValueError("The connection is closed")
            yield

    def close(self) -> None:
        """Closes the session. Closing twice does nothing."""
        if _udf.in_function(self._handle):
            raise RuntimeError("A user-defined function can't use the connection that calls it")
        with self._lock:
            self._finalizer()

    def __enter__(self) -> "Connection":
        return self

    def __exit__(self, *exc) -> None:
        self.close()


def _decoder(type_name: str) -> Optional[Callable[[Any], Any]]:
    """Reads the NaN and infinities of a type, which JSON has as strings."""
    if type_name == "double":
        return lambda v: float(v) if isinstance(v, str) else v
    if type_name.startswith("array[") and type_name.endswith("]"):
        element = _decoder(type_name[len("array["):-1])
        if element:
            return lambda v: None if v is None else [element(x) for x in v]
    return None


def _wait(done: threading.Event) -> None:
    # On Windows, Ctrl-C can't end a wait that has no timeout
    while not done.wait(0.1):
        pass


def _json_options(**options: Any) -> Optional[bytes]:
    """The options that are set as JSON, or None when there are none."""
    given = {k: v for k, v in options.items() if v is not None}
    return json.dumps(given).encode("utf-8") if given else None


def _c_text(text: str) -> bytes:
    """The text for the library, which reads it up to the first NUL character."""
    if "\0" in text:
        raise QueryError("INVALID_ARGUMENT", "The text has a NUL character")
    return text.encode("utf-8")


def _needs_newer_library(what: str) -> NotImplementedError:
    return NotImplementedError(f"This wvlet native library has no {what}; install a newer wvlet")


def _check(response: Optional[str]) -> Dict[str, Any]:
    """The parsed response, or QueryError when it reports a failure."""
    if response is None:
        raise QueryError("INTERNAL_ERROR", "The engine returned no response")
    doc = json.loads(response)
    if not doc.get("success"):
        error = doc.get("error") or {}
        location = error.get("location") or {}
        raise QueryError(error.get("statusCode", "UNKNOWN"), error.get("message", response),
                         location.get("line"), location.get("column"))
    return doc


def connect(base_dir: _Path = None, *, database: _Path = None,
            profile: Optional[str] = None, history: bool = True) -> Connection:
    """Opens a Wvlet engine session.

    Parameters
    ----------
    base_dir : str or path, optional
        The folder that relative file paths in queries resolve against.
        Defaults to the current directory.
    database : str or path, optional
        The L-Store database that keeps the tables: a folder, relative to
        ``base_dir``, or an ``s3://``, ``gs://``, or ``az://`` URI. It is
        created if missing. Without it, tables live in memory.
    profile : str, optional
        The name of a profile in ``~/.wvlet/profiles.json``, whose connectors
        queries can reach.
    history : bool, optional
        Whether queries are recorded in the query history,
        ``~/.wvlet/history`` (default True).

    Raises
    ------
    QueryError
        If the engine can't open, such as for an unknown profile.
    """
    return Connection(base_dir, database=database, profile=profile, history=history)


def query(query: str, base_dir: _Path = None, *, params: Optional[Sequence[Any]] = None,
          language: Optional[str] = None, database: _Path = None,
          profile: Optional[str] = None, history: bool = True) -> "pyarrow.Table":
    """Runs Wvlet statements in a session of their own and returns a ``pyarrow.Table``.

    >>> wvlet.query("from 'orders.parquet' | agg _.count as n").to_pandas()

    Takes the options of :func:`connect` and :meth:`Connection.query`. Use
    :func:`connect` to run several queries over the same definitions and
    tables. Needs ``pyarrow`` (``pip install wvlet[arrow]``).
    """
    with connect(base_dir, database=database, profile=profile, history=history) as conn:
        return conn.query_arrow(query, params, language=language)
