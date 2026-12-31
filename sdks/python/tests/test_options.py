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


import datetime
import decimal
import json
import math
import os
import signal
import subprocess
import sys
import threading
import time
import uuid

import pytest

import wvlet
from wvlet import QueryError, connect
from wvlet._native import load_error, native_lib

if native_lib is None and not os.environ.get("WVLET_REQUIRE_NATIVE"):
    pytest.skip(f"native library unavailable: {load_error}", allow_module_level=True)
# native.yml sets WVLET_REQUIRE_UDF when it tests the library it just built
if not hasattr(native_lib, "wvlet_engine_open_json") and not os.environ.get("WVLET_REQUIRE_UDF"):
    pytest.skip("the native library has no options", allow_module_level=True)

# Runs for minutes unless it is stopped
NUMBERS = "[" + ",".join(f"[{i}]" for i in range(1000)) + "]"
LONG_QUERY = f"""
from {NUMBERS} as a(x)
cross join {NUMBERS} as b(y)
cross join {NUMBERS} as c(z)
cross join {NUMBERS} as d(w)
agg (x * y + z * w).sum as s
"""


@pytest.fixture
def conn():
    with connect() as c:
        yield c


def test_database_keeps_tables_for_another_process(tmp_path):
    with connect(tmp_path, database="data/mydb") as c:
        c.query("from [[1, 'apple'], [2, 'banana']] as t(id, name) save to fruits")
    assert (tmp_path / "data" / "mydb").is_dir()
    code = ("import sys, wvlet\n"
            "with wvlet.connect(database=sys.argv[1]) as c:\n"
            "    print(c.query('from fruits where name = ?', ['banana']).rows)")
    r = subprocess.run([sys.executable, "-c", code, str(tmp_path / "data" / "mydb")],
                       capture_output=True, text=True, timeout=60)
    assert r.stdout.strip() == "[(2, 'banana')]", r.stderr


def test_profile(tmp_path):
    (tmp_path / "profiles.json").write_text(json.dumps({"profiles": [
        {"name": "dev", "connectors": [{"name": "local", "type": "wvlet", "default": True}]}]}))
    code = ("import wvlet\n"
            "print(wvlet.connect(profile='dev').query('select 1 as a').rows)\n"
            "try: wvlet.connect(profile='prod')\n"
            "except wvlet.QueryError as e: print(e.status_code, e.message)")
    r = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=60,
                       env={**os.environ, "WVLET_HOME": str(tmp_path)})
    assert "[(1,)]" in r.stdout, r.stderr
    assert "INVALID_ARGUMENT No profile 'prod'" in r.stdout


def test_history(tmp_path):
    code = ("import os, wvlet\n"
            "with wvlet.connect() as c: c.query('select ? as a', ['secret'])\n"
            "with wvlet.connect(history=False) as c:\n"
            "    c.query('select 2 as b')\n"
            "    c.query(\"import database '\" + os.environ['WVLET_HOME'] + \"/history' as history\")\n"
            "    print(c.query('from history.queries select query, status, client').rows)")
    env = {k: v for k, v in os.environ.items() if k != "WVLET_HISTORY"}
    r = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=60,
                       env={**env, "WVLET_HOME": str(tmp_path)})
    assert r.stdout.strip() == "[('select ? as a', 'succeeded', 'python')]", r.stderr


def test_say_why_a_database_can_not_open(tmp_path):
    file = tmp_path / "file"
    file.write_text("x")
    with pytest.raises(QueryError) as e:
        connect(database=file)
    assert str(file) in e.value.message


def test_params_are_not_query_text(conn):
    conn.query("model fruits = { from [[1, 'apple'], [2, 'banana']] as t(id, name) }")
    assert conn.query("from fruits where name = ?", ["x' or true -- ?"]).rows == []
    assert conn.query("from fruits where id = ? and name = ?", (2, "banana")).rows == [(2, "banana")]


@pytest.mark.parametrize("value, type_name, result", [
    ("it's", "string", "it's"),
    (7, "int", 7),
    (2**53 + 1, "long", 2**53 + 1),
    (-(2**63), "long", -(2**63)),
    (12345678901234567890123, "decimal[23,0]", "12345678901234567890123"),
    (1.0, "double", 1.0),
    (1e-7, "double", 1e-7),
    (True, "boolean", True),
    (None, None, None),
    (decimal.Decimal("1.20"), "decimal[3,2]", "1.20"),
    (datetime.date(2026, 1, 31), "date", "2026-01-31"),
    (datetime.datetime(2026, 1, 31, 1, 2, 3, 456000), "timestamp", None),
    (uuid.UUID(int=1), "string", str(uuid.UUID(int=1))),
])
def test_param_types(conn, value, type_name, result):
    r = conn.query("select ? as v", [value])
    if type_name is not None:
        assert r.columns == [("v", type_name)]
    if result is not None or value is None:
        assert r.rows == [(result,)]


def test_nan_and_infinity(conn):
    r = conn.query("select 'NaN'::double as a, ['-Infinity'::double, 1.5, null] as b, 'NaN' as c")
    a, b, c = r.rows[0]
    assert math.isnan(a)
    assert b == [-math.inf, 1.5, None]
    assert c == "NaN"


def test_params_of_dates_and_times(conn):
    utc = datetime.timezone.utc
    zoned = datetime.datetime(2026, 1, 31, 10, tzinfo=datetime.timezone(datetime.timedelta(hours=9)))
    assert conn.query("select ? = ? as same", [zoned, zoned.astimezone(utc)]).rows == [(True,)]
    r = conn.query("select ? as t, ? as ts",
                   [datetime.time(1, 2, 3), datetime.datetime(2026, 1, 31, 1, 2, 3, 456000)])
    assert r.rows[0][0].startswith("01:02:03")
    assert r.rows[0][1].startswith("2026-01-31 01:02:03.456")


def test_params_of_numpy(conn):
    np = pytest.importorskip("numpy")
    r = conn.query("select ? as i, ? as f, ? as g, ? as b",
                   [np.int64(3), np.float64(1.5), np.float32(0.5), np.bool_(True)])
    assert r.rows == [(3, 1.5, 0.5, True)]
    for value in (np.array([1]), np.datetime64("2026-01-31T00:00:00", "ns")):
        with pytest.raises(TypeError, match="Parameter 1"):
            conn.query("select ? as v", [value])


def test_params_of_pandas(conn):
    pd = pytest.importorskip("pandas")
    r = conn.query("select ? as t", [pd.Timestamp("2026-01-31 01:02:03")])
    assert r.rows[0][0].startswith("2026-01-31 01:02:03")
    with pytest.raises(TypeError, match="Parameter 1 can't be a NaTType"):
        conn.query("select ? as t", [pd.NaT])


def test_refused_params(conn):
    for value in ([1], {"a": 1}, b"x", object()):
        with pytest.raises(TypeError, match="Parameter 1"):
            conn.query("select ? as v", [value])
    for params in ("abc", {"a": 1}):
        with pytest.raises(TypeError, match="params must be a list"):
            conn.query("select ? as v", params)
    for text, params in (("select ? as v", [float("nan")]), ("select 1 as v", [1]),
                         ("select ? as v, ? as w", [1])):
        with pytest.raises(QueryError) as e:
            conn.query(text, params)
        assert e.value.status_code == "INVALID_ARGUMENT"


def test_sql(conn):
    assert conn.query("SELECT ? AS v WHERE 1 = 1", [3], language="sql").rows == [(3,)]
    with pytest.raises(QueryError, match="language"):
        conn.query("select 1", language="python")


def test_arrow_with_options(conn):
    pytest.importorskip("pyarrow")
    assert conn.query_arrow("select ? as v", [3]).to_pydict() == {"v": [3]}
    assert wvlet.query("select ? as v", params=["x"]).to_pydict() == {"v": ["x"]}


def test_cancel_from_another_thread(conn):
    conn.cancel()  # nothing runs
    stop = threading.Event()

    def cancel():
        while not stop.wait(0.2):
            conn.cancel()

    t = threading.Thread(target=cancel)
    t.start()
    try:
        with pytest.raises(QueryError) as e:
            conn.query(LONG_QUERY)
    finally:
        stop.set()
        t.join()
    assert e.value.status_code == "QUERY_CANCELLED"
    assert conn.query("select 1 as a").rows == [(1,)]


@pytest.mark.skipif(sys.platform == "win32", reason="needs a signal to this process")
@pytest.mark.parametrize("method", ["query", "query_arrow"])
def test_ctrl_c_stops_the_query(conn, method):
    if method == "query_arrow":
        pytest.importorskip("pyarrow")
    conn.query("select 1 as a")  # so that the interrupt arrives while the query runs
    timer = threading.Timer(0.5, os.kill, (os.getpid(), signal.SIGINT))
    start = time.monotonic()
    # A shell's background job ignores SIGINT
    previous = signal.signal(signal.SIGINT, signal.default_int_handler)
    try:
        timer.start()
        with pytest.raises(KeyboardInterrupt):
            getattr(conn, method)(LONG_QUERY)
    finally:
        timer.cancel()
        timer.join()
        signal.signal(signal.SIGINT, previous)
    assert time.monotonic() - start < 20
    # The session still works, and keeps its connection
    assert conn.query("select 1 as a").rows == [(1,)]


@pytest.mark.parametrize("error", [KeyboardInterrupt, RuntimeError])
def test_interrupt_while_the_query_thread_starts(conn, monkeypatch, error):
    conn.query("from [[1]] as t(a) save to log")
    start = threading.Thread.start

    def interrupted(thread, before):
        if thread.name != "wvlet-query":
            return start(thread)
        if not before:
            start(thread)
        monkeypatch.undo()
        raise error("interrupted")

    for before in (True, False):
        monkeypatch.setattr(threading.Thread, "start", lambda t, b=before: interrupted(t, b))
        with pytest.raises(error):
            conn.query("from [[2]] as t(a) append to log")
        rows = conn.query("from log").rows
        time.sleep(0.2)
        # The query ended, or never started, when the error was raised
        assert conn.query("from log").rows == rows
        assert rows.count((2,)) <= (0 if before else 1)
        conn.query("from [[1]] as t(a) save to log")


def test_query_while_python_exits():
    code = ("import atexit, wvlet\n"
            "c = wvlet.connect()\n"
            "atexit.register(lambda: print(c.query('select 1 as a').rows))")
    r = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=60)
    assert r.stdout.strip() == "[(1,)]", r.stderr
