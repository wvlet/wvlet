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

"""User-defined functions registered on a connection."""

import datetime
import math
import os

import pytest

import wvlet
from wvlet import QueryError, connect
from wvlet._native import load_error, native_lib

# The quick test runs against main's library, which may predate user-defined functions;
# native.yml sets WVLET_REQUIRE_UDF when it tests the library it just built
if native_lib is None or not hasattr(native_lib, "wvlet_engine_create_function"):
    if not os.environ.get("WVLET_REQUIRE_UDF"):
        pytest.skip(f"no user-defined functions in the native library ({load_error or 'too old'})",
                    allow_module_level=True)

TPCH_DATA = os.environ.get(
    "WVLET_TPCH_DATA",
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "..", "spec", "tpch", "data"),
)

ROWS = "from [[1, 'a b'], [2, 'c'], [3, null]] as t(id, text)"


@pytest.fixture
def conn():
    with connect(base_dir=TPCH_DATA) as c:
        yield c


def test_call_a_function_declared_by_annotations(conn):
    def plus_one(x: int) -> int:
        return None if x is None else x + 1

    conn.create_function("plus_one", plus_one)
    r = conn.query(f"{ROWS} select id, plus_one(id) as y")
    assert r.rows == [(1, 2), (2, 3), (3, 4)]
    assert r.columns[1] == ("y", "long")


def test_declare_types_with_arguments(conn):
    conn.create_function("text_len", lambda s: None if s is None else len(s),
                         args=["string"], returns="int")
    conn.create_function("label", lambda i, s: f"{i}:{s}", args="i: long, s: string",
                         returns=str)
    r = conn.query(f"{ROWS} select text_len(text) as n, label(id, text) as l")
    assert r.rows == [(3, "1:a b"), (1, "2:c"), (None, "3:None")]


def test_values_of_each_type(conn):
    seen = []

    def check(d: datetime.date, ts: datetime.datetime, f: float, b: bool) -> str:
        seen.append((d, ts, f, b))
        return "ok"

    conn.create_function("check", check)
    conn.create_function("next_day", lambda d: d + datetime.timedelta(days=1),
                         args=[datetime.date], returns=datetime.date)
    conn.create_function("nan", lambda: float("nan"), args=[], returns="double")
    r = conn.query("select check('2026-12-12'::date, '2026-12-12 10:30:00'::timestamp, "
                   "1.5::double, true) as c, next_day('2026-12-31'::date) as d, nan() as n")
    assert seen == [(datetime.date(2026, 12, 12), datetime.datetime(2026, 12, 12, 10, 30),
                     1.5, True)]
    assert r.rows[0][:2] == ("ok", "2027-01-01")
    assert math.isnan(r.rows[0][2])


def test_decorated_function(conn):
    @wvlet.udf(returns="string", deterministic=True)
    def shout(s: str):
        return s and s.upper()

    conn.create_function("shout", shout)
    assert [row[0] for row in conn.query(f"{ROWS} select shout(text)").rows] == ["A B", "C", None]


def test_table_function_class(conn):
    @wvlet.udtf(returns="token: string, pos: int")
    class Tokens:
        def eval(self, text: str):
            if text is None:
                return
            for i, t in enumerate(text.split()):
                yield t, i

    conn.create_table_function("tokens", Tokens)
    r = conn.query(f"{ROWS} apply tokens(text) select id, token, pos")
    assert r.rows == [(1, "a", 0), (1, "b", 1), (2, "c", 0)]


def test_table_function_rows_as_dicts_and_single_values(conn):
    def n_rows(n: int):
        return [{"i": i} for i in range(n)]

    conn.create_table_function("n_rows", n_rows, returns="i: long")
    conn.create_table_function("chars", lambda s: list(s or ""), args=["string"],
                               returns=["c: string"])
    assert conn.query(f"{ROWS} apply n_rows(id) | agg _.count as n").rows == [(6,)]
    assert conn.query(f"{ROWS} apply chars(text) select c").rows == [("a",), (" ",), ("b",), ("c",)]


def test_arrow_function(conn):
    pa = pytest.importorskip("pyarrow")
    import pyarrow.compute as pc

    def double_it(x):
        assert isinstance(x, pa.Array)
        return pc.multiply(x, 2)

    conn.create_function("double_it", double_it, args=["long"], returns="long", kind="arrow")
    assert conn.query(f"{ROWS} select double_it(id)").rows == [(2,), (4,), (6,)]


@pytest.fixture(params=[True, False], ids=["arrow_c_data", "json"])
def arrow_transport(request):
    """Runs a test over the Arrow C Data Interface and over JSON batches."""
    pytest.importorskip("pyarrow")
    if request.param and not hasattr(native_lib, "wvlet_engine_create_arrow_function"):
        if os.environ.get("WVLET_REQUIRE_UDF"):
            pytest.fail("the native library has no wvlet_engine_create_arrow_function")
        pytest.skip("no Arrow C Data Interface in the native library")
    saved = wvlet.functions.use_arrow_c_data
    wvlet.functions.use_arrow_c_data = request.param
    yield request.param
    wvlet.functions.use_arrow_c_data = saved


def test_arrow_function_types(conn, arrow_transport):
    import pyarrow as pa
    import pyarrow.compute as pc

    conn.create_function("shout", lambda s: pc.binary_join_element_wise(s, "!", ""),
                         args=["string"], returns="string", kind="arrow")
    conn.create_function("half", lambda x: pc.divide(pc.cast(x, pa.float64()), 2),
                         args=["long"], returns="double", kind="arrow")
    # A list answer and an int32 answer for a long function are converted
    conn.create_function("ones", lambda x: [1] * len(x), args=["long"], returns="long", kind="arrow")
    conn.create_function("is_even", lambda x: pc.equal(pc.bit_wise_and(x, 1), 0),
                         args=["long"], returns="boolean", kind="arrow")
    conn.create_function("next_day", lambda d: pc.add(d, pa.scalar(datetime.timedelta(days=1))),
                         args=["date"], returns="date", kind="arrow")
    conn.create_function("same_ts", lambda t: t, args=["timestamp"], returns="timestamp",
                         kind="arrow")
    r = conn.query(f"{ROWS} select shout(text), half(id), ones(id), is_even(id), "
                   "next_day('2026-12-31'::date), same_ts('2026-12-13 10:20:30.123456'::timestamp)")
    assert [row[:4] for row in r.rows] == [
        ("a b!", 0.5, 1, False), ("c!", 1.0, 1, True), (None, 1.5, 1, False)]
    assert str(r.rows[0][4]) == "2027-01-01"
    assert "2026-12-13" in str(r.rows[0][5]) and "10:20:30.123456" in str(r.rows[0][5])


def test_arrow_function_answering_a_slice(conn, arrow_transport):
    import pyarrow as pa

    # A slice has a nonzero offset into its buffers
    conn.create_function("shifted", lambda x: pa.array([None] + x.to_pylist() + [None]).slice(1, len(x)),
                         args=["long"], returns="long", kind="arrow")
    conn.create_function("shifted_s", lambda s: pa.array(["z"] + s.to_pylist()).slice(1),
                         args=["string"], returns="string", kind="arrow")
    r = conn.query(f"{ROWS} select shifted(id), shifted_s(text)")
    assert r.rows == [(1, "a b"), (2, "c"), (3, None)]


def test_arrow_function_errors(conn, arrow_transport):
    def boom(x):
        raise ValueError("arrow boom")

    conn.create_function("boom", boom, args=["long"], returns="long", kind="arrow")
    with pytest.raises(QueryError) as e:
        conn.query(f"{ROWS} select boom(id)")
    assert e.value.status_code == "UDF_ERROR"
    assert "arrow boom" in str(e.value)

    conn.create_function("short", lambda x: [1], args=["long"], returns="long", kind="arrow")
    with pytest.raises(QueryError) as e:
        conn.query(f"{ROWS} select short(id)")
    assert e.value.status_code == "UDF_ERROR"


def test_arrow_table_function(conn, arrow_transport):
    import pyarrow as pa
    import pyarrow.compute as pc

    def tokens(text):
        input_rows, tokens, positions = [], [], []
        for i, t in enumerate(text.to_pylist()):
            for j, tok in enumerate((t or "").split()):
                input_rows.append(i)
                tokens.append(tok)
                positions.append(j)
        return pa.table({"_input": input_rows, "token": tokens, "pos": positions})

    conn.create_table_function("tokens", tokens, args=["string"], returns="token: string, pos: int",
                               kind="arrow")
    r = conn.query(f"{ROWS} apply tokens(text) select id, token, pos")
    assert r.rows == [(1, "a", 0), (1, "b", 1), (2, "c", 0)]

    @wvlet.udtf(returns="x2: long", kind="arrow")
    class Twice:
        def eval(self, x: int):
            return {"_input": pc.indices_nonzero(pc.greater(x, 1)),
                    "x2": pc.multiply(pc.filter(x, pc.greater(x, 1)), 2)}

    conn.create_table_function("twice", Twice)
    assert conn.query(f"{ROWS} apply twice(id) select id, x2").rows == [(2, 4), (3, 6)]


def test_arrow_function_over_many_batches(conn, arrow_transport):
    import pyarrow.compute as pc

    conn.create_function("tag7", lambda k: pc.divide(k, 1), args=["long"], returns="long",
                         kind="arrow")
    both = "from 'lineitem.parquet' | concat { from 'lineitem.parquet' }"
    r = conn.query(f"{both} | agg _.count as n, tag7(l_orderkey).sum as s")
    expected = conn.query(f"{both} | agg _.count as n, l_orderkey.sum as s")
    assert r.rows == expected.rows


def test_many_batches_on_engine_threads(conn):
    def tag(k: int) -> int:
        return k % 7

    conn.create_function("tag", tag)
    both = "from 'lineitem.parquet' | concat { from 'lineitem.parquet' }"
    r = conn.query(f"{both} | agg _.count as n, tag(l_orderkey).sum as s")
    expected = conn.query(f"{both} | agg _.count as n, (l_orderkey % 7).sum as s")
    assert r.rows == expected.rows
    assert r.rows[0][0] > 10000


def test_exception_fails_the_query(conn):
    def boom(x: int) -> int:
        raise ValueError("bad value")

    conn.create_function("boom", boom)
    with pytest.raises(QueryError) as e:
        conn.query(f"{ROWS} select boom(id)")
    assert e.value.status_code == "UDF_ERROR"
    assert "boom" in e.value.message and "ValueError: bad value" in e.value.message
    # The session still works
    assert conn.query("select 1 as x").rows == [(1,)]


def test_wrong_results_fail_the_query(conn):
    conn.create_function("not_a_long", lambda x: "abc", args=["long"], returns="long")
    conn.create_function("an_object", lambda x: object(), args=["long"], returns="string")
    for q in ["not_a_long(id)", "an_object(id)"]:
        with pytest.raises(QueryError) as e:
            conn.query(f"{ROWS} select {q}")
        assert e.value.status_code == "UDF_ERROR"


def test_function_cannot_query_its_connection(conn):
    conn.create_function("nested", lambda x: conn.query("select 1").rows[0][0], args=["long"],
                         returns="long")
    with pytest.raises(QueryError) as e:
        conn.query(f"{ROWS} select nested(id)")
    assert "can't use the connection" in e.value.message
    conn.create_function("drops", lambda x: conn.drop_function("f") or 0, args=["long"],
                         returns="long")
    with pytest.raises(QueryError):
        conn.query(f"{ROWS} select drops(id)")
    # Another connection is fine
    with connect() as other:
        conn.create_function("other", lambda x: other.query("select 7").rows[0][0],
                             args=["long"], returns="long")
        assert conn.query("select other(1)").rows == [(7,)]


def test_replace_and_drop(conn):
    conn.create_function("f", lambda x: 1, args=["long"], returns="long")
    conn.create_function("f", lambda x: 2, args=["long"], returns="long")
    assert conn.query("select f(0)").rows == [(2,)]
    conn.drop_function("f")
    with pytest.raises(QueryError):
        conn.query("select f(0)")


def test_invalid_declarations(conn):
    with pytest.raises(QueryError) as e:
        conn.create_function("abs", lambda x: x, args=["long"], returns="long")
    assert e.value.status_code == "INVALID_ARGUMENT"
    with pytest.raises(TypeError):
        conn.create_function("f", lambda x: x)
    with pytest.raises(TypeError):
        conn.create_function("f", lambda x: x, args=["list"], returns="long")
    with pytest.raises(TypeError):
        conn.create_table_function("t", lambda x: [], args=["long"])
