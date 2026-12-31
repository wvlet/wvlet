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


import os
import threading

import pytest

import wvlet
from wvlet import QueryError, connect
from wvlet._native import load_error, native_lib

# CI sets WVLET_REQUIRE_NATIVE so that a wheel whose library fails to load fails the tests
if native_lib is None and not os.environ.get("WVLET_REQUIRE_NATIVE"):
    pytest.skip(f"native library unavailable: {load_error}", allow_module_level=True)

# spec/tpch/data in the repository
TPCH_DATA = os.environ.get(
    "WVLET_TPCH_DATA",
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "..", "spec", "tpch", "data"),
)


@pytest.fixture
def conn():
    with connect(base_dir=TPCH_DATA) as c:
        yield c


def test_query_a_parquet_file(conn):
    r = conn.query("from 'nation.parquet' where n_regionkey = 1 | agg _.count as n")
    assert r.columns == [("n", "long")]
    assert r.rows == [(5,)]
    assert r.to_dicts() == [{"n": 5}]


def test_definitions_stay_in_the_session(conn):
    conn.query("model nation = { from 'nation.parquet' }")
    assert conn.query("from nation | agg _.count as n").rows == [(25,)]
    conn.query("model nation = { from 'nation.parquet' where n_regionkey = 1 }")
    assert conn.query("from nation | agg _.count as n").rows == [(5,)]


def test_sessions_are_separate():
    with connect(base_dir=TPCH_DATA) as a, connect(base_dir=TPCH_DATA) as b:
        a.query("model nation = { from 'nation.parquet' }")
        with pytest.raises(QueryError):
            b.query("from nation")


def test_values():
    with connect() as c:
        r = c.query("select 1 as i, 1.5::double as f, 1.5 as d, '2024-01-02'::date as dt, "
                    "'日本語 ✓' as s, null as z, true as b")
        # Decimals and dates are strings, so no precision is lost
        assert r.rows == [(1, 1.5, "1.5", "2024-01-02", "日本語 ✓", None, True)]
        assert r.columns[2] == ("d", "decimal[2,1]")


def test_errors(conn):
    with pytest.raises(QueryError) as e:
        conn.query("from no_such_table")
    assert e.value.status_code == "TABLE_NOT_FOUND"
    with pytest.raises(QueryError) as e:
        conn.query("from 'nation.parquet'\nselect (")
    assert e.value.line == 2
    # The session still works after a failed query
    assert len(conn.query("from 'region.parquet'")) == 5


def test_close():
    c = connect(base_dir=TPCH_DATA)
    c.close()
    c.close()
    assert c.closed
    with pytest.raises(ValueError):
        c.query("select 1")


def test_threads_share_a_connection(conn):
    results = []

    def run():
        results.append(conn.query("from 'nation.parquet' | agg _.count as n").rows)

    threads = [threading.Thread(target=run) for _ in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert results == [[(25,)]] * 4


def test_compile_and_engine_share_the_library():
    assert "select" in wvlet.compile("select 1 as x").lower()


@pytest.fixture
def pa():
    # native.yml sets WVLET_REQUIRE_UDF when it tests the library it just built; an older one lacks
    # the call
    if not hasattr(native_lib, "wvlet_engine_query_arrow") and not os.environ.get("WVLET_REQUIRE_UDF"):
        pytest.skip("the native library has no Arrow results")
    return pytest.importorskip("pyarrow")


def test_arrow_results_keep_types(pa, conn):
    t = conn.query_arrow(
        "from 'orders.parquet' select o_orderkey, o_totalprice, o_orderdate, o_comment order by o_orderkey limit 3")
    assert isinstance(t, pa.Table)
    assert t.num_rows == 3
    assert t.column_names == ["o_orderkey", "o_totalprice", "o_orderdate", "o_comment"]
    assert pa.types.is_date32(t.schema.field("o_orderdate").type)
    rows = conn.query(
        "from 'orders.parquet' select o_orderkey, o_orderdate order by o_orderkey limit 3").rows
    assert [(r["o_orderkey"], r["o_orderdate"].isoformat()) for r in t.to_pylist()] == rows


def test_arrow_result_of_every_row(pa, conn):
    n, total = conn.query("from 'lineitem.parquet' agg _.count as n, l_orderkey.sum as s").rows[0]
    t = conn.query_arrow("from 'lineitem.parquet'")
    assert t.num_rows == n
    assert sum(t["l_orderkey"].to_pylist()) == int(total)


def test_arrow_result_with_nulls_and_no_rows(pa, conn):
    t = conn.query_arrow("from [[1, 'a'], [null, null]] as t(id, name)")
    assert t.to_pydict() == {"id": [1, None], "name": ["a", None]}
    empty = conn.query_arrow("from [[1, 'a']] as t(id, name) where id > 1")
    assert empty.num_rows == 0
    assert empty.schema.names == ["id", "name"]
    assert conn.query_arrow("model m = { from [[1]] as t(id) }").num_columns == 0
    assert pa.types.is_string(t.schema.field("name").type)


def test_arrow_query_errors(pa, conn):
    with pytest.raises(QueryError) as e:
        conn.query_arrow("from no_such_table")
    assert e.value.status_code == "TABLE_NOT_FOUND"
    assert conn.query("select 1 as x").rows == [(1,)]


def test_module_level_query(pa):
    t = wvlet.query("from 'nation.parquet' | agg _.count as n", base_dir=TPCH_DATA)
    assert t.to_pydict() == {"n": [25]}


def test_text_with_a_nul_character_is_refused(tmp_path, pa):
    # The library would run only the text before it
    with connect(tmp_path) as conn:
        for call in (conn.query, conn.query_arrow, conn.drop_function):
            with pytest.raises(QueryError, match="NUL") as e:
                call("from [[1], [2]] as t(a)\0 where a = 1")
            assert e.value.status_code == "INVALID_ARGUMENT"
        assert conn.query("select 1 as a").rows == [(1,)]
