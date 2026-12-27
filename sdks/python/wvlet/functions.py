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

"""User-defined functions: Python code that Wvlet queries call.

Register a function on a connection, then call it in a query::

    >>> def score(text: str) -> float:
    ...     return len(text) / 10
    >>> conn.create_function("score", score)
    >>> conn.query("from reviews select text, score(text)")

A table function is a class whose ``eval`` yields rows; ``apply`` calls it::

    >>> @wvlet.udtf(returns="token: string, pos: int")
    ... class Tokens:
    ...     def eval(self, text: str):
    ...         for i, t in enumerate(text.split()):
    ...             yield t, i
    >>> conn.create_table_function("tokens", Tokens)
    >>> conn.query("from docs | apply tokens(text) | select id, token, pos")

The engine calls a function once per batch of rows, from its own threads. Calls
take the GIL, so Python functions of one process run one batch at a time.
"""

import ctypes
import datetime
import decimal
import inspect
import json
import math
import threading
import traceback
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple, Union

from ._native import ARROW_FUNCTION_CALLBACK, FUNCTION_CALLBACK

#: Wvlet type names that functions take and return
TYPES = ("boolean", "int", "long", "double", "string", "date", "timestamp")

_PYTHON_TYPES = {
    bool: "boolean",
    int: "long",
    float: "double",
    str: "string",
    datetime.datetime: "timestamp",
    datetime.date: "date",
}

_ArgSpec = Union[str, type, Sequence[Union[str, type, Tuple[str, Union[str, type]]]], None]

_state = threading.local()

#: Whether kind="arrow" functions cross into the engine through the Arrow C Data
#: Interface when the library has it; False sends JSON batches (for benchmarks)
use_arrow_c_data = True


def in_function(engine: int) -> bool:
    """Whether the current thread runs a user-defined function for the engine handle `engine`."""
    return getattr(_state, "engine", None) == engine


def udf(returns: Union[str, type, None] = None, args: _ArgSpec = None, *,
        kind: str = "row", deterministic: bool = False):
    """Declares a scalar function for :meth:`Connection.create_function`.

    Parameters
    ----------
    returns : str or type, optional
        The Wvlet type of the result, such as ``"double"``. Defaults to the
        function's return annotation.
    args : optional
        The parameter types, such as ``["string", "long"]`` or
        ``"text: string, n: long"``. Defaults to the parameter annotations.
    kind : str
        ``"row"`` calls the function once per row with Python values;
        ``"arrow"`` calls it once per batch with ``pyarrow`` arrays and expects
        an array (or a list) of one value per row back.
    deterministic : bool
        Whether equal arguments always give equal results.
    """
    def wrap(fn):
        fn.__wvlet_udf__ = {"returns": returns, "args": args, "kind": kind,
                            "deterministic": deterministic}
        return fn
    return wrap


def udtf(returns: Union[str, Sequence[Any]], args: _ArgSpec = None, *,
         kind: str = "row", deterministic: bool = False):
    """Declares a table function for :meth:`Connection.create_table_function`.

    The decorated class has an ``eval`` method that takes one row's arguments
    and yields (or returns) its output rows, each a tuple of one value per
    column (a dict keyed by column name, or a single value for one column).
    Each batch gets a new instance, so ``eval`` may keep state across the rows
    of a batch.

    Parameters
    ----------
    returns : str or list
        The columns, such as ``"token: string, pos: int"``.
    args : optional
        The parameter types, as for :func:`udf`. Defaults to the annotations of
        ``eval``.
    kind : str
        ``"row"`` calls ``eval`` once per row; ``"arrow"`` calls it once per
        batch with ``pyarrow`` arrays (see
        :meth:`Connection.create_table_function`).
    """
    def wrap(cls):
        cls.__wvlet_udtf__ = {"returns": returns, "args": args, "kind": kind,
                              "deterministic": deterministic}
        return cls
    return wrap


def _type_name(t: Union[str, type], what: str) -> str:
    if isinstance(t, type):
        if t not in _PYTHON_TYPES:
            raise TypeError(f"{what}: no Wvlet type for {t.__name__}; use one of {', '.join(TYPES)}")
        return _PYTHON_TYPES[t]
    name = str(t).strip().lower()
    if name not in TYPES:
        raise TypeError(f"{what}: unknown type {t!r}; use one of {', '.join(TYPES)}")
    return name


def _columns(spec: Any, what: str) -> List[Tuple[str, str]]:
    """(name, type) pairs from "a: string, b: long", a list of such strings, or of tuples."""
    items = spec.split(",") if isinstance(spec, str) else list(spec)
    columns = []
    for item in items:
        if isinstance(item, tuple):
            name, t = item
        else:
            name, sep, t = str(item).partition(":")
            if not sep:
                raise TypeError(f"{what}: {item!r} needs a name and a type, like 'x: long'")
        columns.append((name.strip(), _type_name(t, what)))
    return columns


def _signature(fn: Callable, skip_self: bool) -> Optional[List[inspect.Parameter]]:
    """The positional parameters of `fn`, or None when its signature can't be read."""
    try:
        sig = inspect.signature(fn, eval_str=True)
    except (TypeError, ValueError, NameError):
        return None
    params = [p for p in sig.parameters.values()
              if p.kind in (p.POSITIONAL_ONLY, p.POSITIONAL_OR_KEYWORD)]
    return params[1:] if skip_self else params


def _params(args: _ArgSpec, fn: Callable, skip_self: bool, what: str) -> List[Tuple[str, str]]:
    params = _signature(fn, skip_self)
    if args is None:
        if params is None:
            raise TypeError(f"{what}: can't read the signature; give args=[...]")
        missing = [p.name for p in params if p.annotation is inspect.Parameter.empty]
        if missing:
            raise TypeError(f"{what}: give args=[...] or annotate the parameters {', '.join(missing)}")
        return [(p.name, _type_name(p.annotation, what)) for p in params]
    items = args.split(",") if isinstance(args, str) else list(args)
    result = []
    for i, item in enumerate(items):
        if isinstance(item, tuple):
            name, t = item
        elif isinstance(item, str) and ":" in item:
            name, _, t = item.partition(":")
        else:
            name, t = (params[i].name if params and i < len(params) else f"arg{i}"), item
        result.append((str(name).strip(), _type_name(t, what)))
    return result


def _decoder(t: str) -> Callable[[Any], Any]:
    if t == "double":
        return lambda v: float(v) if isinstance(v, str) else v
    if t == "date":
        return lambda v: datetime.date.fromisoformat(v) if isinstance(v, str) else v
    if t == "timestamp":
        return lambda v: datetime.datetime.fromisoformat(v) if isinstance(v, str) else v
    return lambda v: v


def _decode(batch: Dict[str, Any], types: Sequence[str]) -> Tuple[int, List[List[Any]]]:
    columns = []
    for values, t in zip(batch["columns"], types):
        dec = _decoder(t)
        columns.append([None if v is None else dec(v) for v in values])
    return batch["size"], columns


def _encode(v: Any) -> Any:
    if v is None or isinstance(v, (bool, int, str)):
        return v
    if isinstance(v, float):
        if math.isnan(v):
            return "NaN"
        if math.isinf(v):
            return "Infinity" if v > 0 else "-Infinity"
        return v
    if isinstance(v, datetime.datetime):
        return v.isoformat(sep=" ")
    if isinstance(v, datetime.date):
        return v.isoformat()
    if isinstance(v, decimal.Decimal):
        return str(v)
    if hasattr(v, "item"):  # numpy scalars
        return _encode(v.item())
    raise TypeError(f"can't return a value of type {type(v).__name__}: {v!r}")


def _dumps(doc: Any) -> bytes:
    return json.dumps(doc, allow_nan=False, separators=(",", ":")).encode("utf-8")


def _arrow(feature: str = "kind='arrow'"):
    try:
        import pyarrow
        return pyarrow
    except ImportError as e:
        raise ImportError(f"{feature} needs pyarrow: pip install 'wvlet[arrow]'") from e


def _arrow_type(pa, t: str):
    return {
        "boolean": pa.bool_(), "int": pa.int32(), "long": pa.int64(), "double": pa.float64(),
        "string": pa.string(), "date": pa.date32(), "timestamp": pa.timestamp("us"),
    }[t]


def scalar_compute(fn: Callable, types: Sequence[str], kind: str) -> Callable[[Dict[str, Any]], bytes]:
    """The batch computation of a scalar function: batch dict in, answer JSON out."""
    if kind == "row":
        def compute(batch):
            size, columns = _decode(batch, types)
            if columns:
                values = [fn(*row) for row in zip(*columns)]
            else:
                values = [fn() for _ in range(size)]
            return _dumps([_encode(v) for v in values])
    elif kind == "arrow":
        pa = _arrow()

        def compute(batch):
            _, columns = _decode(batch, types)
            arrays = [pa.array(c, type=_arrow_type(pa, t)) for c, t in zip(columns, types)]
            out = fn(*arrays)
            values = out.to_pylist() if hasattr(out, "to_pylist") else list(out)
            return _dumps([_encode(v) for v in values])
    else:
        raise ValueError(f"unknown kind {kind!r}; use 'row' or 'arrow'")
    return compute


def _arrow_result(pa, out: Any, t: str, what: str):
    """`out` (an array, a chunked array, or a sequence of values) as an array of type `t`."""
    typ = _arrow_type(pa, t)
    if isinstance(out, pa.ChunkedArray):
        out = out.combine_chunks()
    if not isinstance(out, pa.Array):
        if hasattr(out, "to_numpy") and not isinstance(out, (list, tuple)):
            out = out.to_numpy()  # pandas Series
        out = pa.array(out, type=typ)
    if isinstance(out, pa.DictionaryArray):
        out = out.dictionary_decode()
    if out.type != typ:
        try:
            out = out.cast(typ)
        except (pa.ArrowInvalid, pa.ArrowNotImplementedError) as e:
            raise TypeError(f"{what}: can't convert {out.type} to {t}: {e}") from None
    return out


def _arrow_table_result(pa, out: Any, columns: Sequence[Tuple[str, str]]):
    """A table function's answer (a table, record batch, or dict of columns, with an
    ``_input`` column) as a struct array of the input rows, then the declared columns."""
    if isinstance(out, dict):
        get = out.get
    elif hasattr(out, "column_names"):
        names = set(out.column_names)
        get = lambda c: out.column(c) if c in names else None
    else:
        raise TypeError("an Arrow table function returns a pyarrow Table, RecordBatch, or dict "
                        f"of columns with an _input column, not {type(out).__name__}")
    arrays = []
    for name, t in [("_input", "long")] + list(columns):
        col = get(name)
        if col is None:
            raise ValueError(f"the result has no {name} column")
        arrays.append(_arrow_result(pa, col, t, f"column {name}"))
    return pa.StructArray.from_arrays(arrays, names=["_input"] + [c for c, _ in columns])


def scalar_arrow_compute(fn: Callable, return_type: str) -> Callable[[int, int, int, int], None]:
    """The Arrow C Data computation of a kind="arrow" scalar function: it imports the
    batch at (batch, schema) and exports its answer to (out, out_schema)."""
    pa = _arrow()

    def compute(batch_ptr, schema_ptr, out_ptr, out_schema_ptr):
        batch = pa.RecordBatch._import_from_c(batch_ptr, schema_ptr)
        out = _arrow_result(pa, fn(*batch.columns), return_type, "result")
        out._export_to_c(out_ptr, out_schema_ptr)
    return compute


def table_arrow_compute(target: Any, columns: Sequence[Tuple[str, str]]
                        ) -> Callable[[int, int, int, int], None]:
    """The Arrow C Data computation of a kind="arrow" table function."""
    pa = _arrow()

    def compute(batch_ptr, schema_ptr, out_ptr, out_schema_ptr):
        batch = pa.RecordBatch._import_from_c(batch_ptr, schema_ptr)
        fn = target().eval if inspect.isclass(target) else target
        _arrow_table_result(pa, fn(*batch.columns), columns)._export_to_c(out_ptr, out_schema_ptr)
    return compute


def table_arrow_json_compute(target: Any, types: Sequence[str],
                             columns: Sequence[Tuple[str, str]]) -> Callable[[Dict[str, Any]], bytes]:
    """A kind="arrow" table function over JSON batches, for libraries without Arrow."""
    pa = _arrow()

    def compute(batch):
        _, args = _decode(batch, types)
        arrays = [pa.array(c, type=_arrow_type(pa, t)) for c, t in zip(args, types)]
        fn = target().eval if inspect.isclass(target) else target
        out = _arrow_table_result(pa, fn(*arrays), columns)
        values = [f.to_pylist() for f in out.flatten()]
        return _dumps({"inputRows": values[0],
                       "columns": [[_encode(v) for v in c] for c in values[1:]]})
    return compute


def table_compute(target: Any, types: Sequence[str],
                  columns: Sequence[str]) -> Callable[[Dict[str, Any]], bytes]:
    """The batch computation of a table function (a class with eval, or a function)."""
    n = len(columns)

    def compute(batch):
        _, args = _decode(batch, types)
        size = batch["size"]
        fn = target().eval if inspect.isclass(target) else target
        input_rows: List[int] = []
        out: List[List[Any]] = [[] for _ in range(n)]
        rows = zip(*args) if args else (() for _ in range(size))
        for i, row in enumerate(rows):
            result = fn(*row)
            if result is None:
                continue
            for r in result:
                if isinstance(r, dict):
                    values = [r.get(c) for c in columns]
                elif isinstance(r, (tuple, list)):
                    values = r
                elif n == 1:
                    values = (r,)
                else:
                    raise TypeError(f"eval gave {r!r}; give a tuple of {n} values")
                if len(values) != n:
                    raise ValueError(f"eval gave a row of {len(values)} values for {n} columns")
                input_rows.append(i)
                for j, v in enumerate(values):
                    out[j].append(_encode(v))
        return _dumps({"inputRows": input_rows, "columns": out})
    return compute


def callback(lib: ctypes.CDLL, engine: int, compute: Callable[[Dict[str, Any]], bytes]):
    """A C callback running `compute` for `engine` on its threads; ctypes takes the GIL for it."""
    def call(_user_data, batch_json, call_ptr):
        _state.engine = engine
        try:
            answer = compute(json.loads(batch_json))
            lib.wvlet_function_set_result(call_ptr, answer)
        except BaseException as e:  # an exception must not cross into the engine
            message = traceback.format_exception_only(type(e), e)[-1].strip()
            lib.wvlet_function_set_error(call_ptr, message.encode("utf-8", "replace"))
        finally:
            _state.engine = None
    return FUNCTION_CALLBACK(call)


def arrow_callback(lib: ctypes.CDLL, engine: int, compute: Callable[[int, int, int, int], None]):
    """A C callback running an Arrow C Data `compute` for `engine` on its threads."""
    def call(_user_data, batch, schema, out, out_schema, call_ptr):
        _state.engine = engine
        try:
            compute(batch, schema, out, out_schema)
        except BaseException as e:  # an exception must not cross into the engine
            message = traceback.format_exception_only(type(e), e)[-1].strip()
            lib.wvlet_function_set_error(call_ptr, message.encode("utf-8", "replace"))
        finally:
            _state.engine = None
    return ARROW_FUNCTION_CALLBACK(call)


def scalar_spec(name: str, fn: Callable, args: _ArgSpec, returns: Any, kind: Optional[str],
                deterministic: Optional[bool]
                ) -> Tuple[Dict[str, Any], Callable, Optional[Callable]]:
    """The JSON spec, the JSON batch computation, and (for kind="arrow") the Arrow C Data
    computation of a scalar function."""
    if not callable(fn):
        raise TypeError(f"function {name}: {fn!r} is not callable")
    meta = getattr(fn, "__wvlet_udf__", {})
    args = args if args is not None else meta.get("args")
    returns = returns if returns is not None else meta.get("returns")
    kind = kind or meta.get("kind") or "row"
    deterministic = deterministic if deterministic is not None else meta.get("deterministic", False)
    what = f"function {name}"
    params = _params(args, fn, False, what)
    if returns is None:
        try:
            ann = inspect.signature(fn, eval_str=True).return_annotation
        except (TypeError, ValueError, NameError):
            ann = inspect.Signature.empty
        if ann is inspect.Signature.empty:
            raise TypeError(f"{what}: give returns=... or annotate the return type")
        returns = ann
    return_type = _type_name(returns, what)
    spec = {"name": name, "params": [{"name": p, "type": t} for p, t in params],
            "returns": return_type, "deterministic": bool(deterministic)}
    arrow = scalar_arrow_compute(fn, return_type) if kind == "arrow" else None
    return spec, scalar_compute(fn, [t for _, t in params], kind), arrow


def table_spec(name: str, target: Any, args: _ArgSpec, returns: Any, kind: Optional[str],
               deterministic: Optional[bool]
               ) -> Tuple[Dict[str, Any], Callable, Optional[Callable]]:
    """The JSON spec, the JSON batch computation, and (for kind="arrow") the Arrow C Data
    computation of a table function."""
    what = f"table function {name}"
    meta = getattr(target, "__wvlet_udtf__", {})
    args = args if args is not None else meta.get("args")
    kind = kind or meta.get("kind") or "row"
    if kind not in ("row", "arrow"):
        raise ValueError(f"unknown kind {kind!r}; use 'row' or 'arrow'")
    returns = returns if returns is not None else meta.get("returns")
    deterministic = deterministic if deterministic is not None else meta.get("deterministic", False)
    if inspect.isclass(target):
        if not callable(getattr(target, "eval", None)):
            raise TypeError(f"{what}: class {target.__name__} has no eval method")
        params = _params(args, target.eval, True, what)
    elif callable(target):
        params = _params(args, target, False, what)
    else:
        raise TypeError(f"{what}: {target!r} is neither a class with eval nor a function")
    if returns is None:
        raise TypeError(f"{what}: give returns='name: type, ...'")
    columns = _columns(returns, what)
    spec = {"name": name, "params": [{"name": p, "type": t} for p, t in params],
            "columns": [{"name": c, "type": t} for c, t in columns],
            "deterministic": bool(deterministic)}
    types = [t for _, t in params]
    if kind == "arrow":
        return spec, table_arrow_json_compute(target, types, columns), table_arrow_compute(
            target, columns)
    return spec, table_compute(target, types, [c for c, _ in columns]), None
