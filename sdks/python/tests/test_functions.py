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
