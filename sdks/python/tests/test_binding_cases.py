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

"""Runs spec/bindings/cases.json, which every language binding runs too, on one connection."""

import datetime
import decimal
import json
import math
import os
import subprocess
import sys

import pytest

from wvlet import QueryError, connect

# An older library, such as main's in the quick CI job, can lack what the cases test
if not os.environ.get("WVLET_REQUIRE_UDF"):
    pytest.skip("needs the library of this revision", allow_module_level=True)

CASES_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                          "..", "..", "..", "spec", "bindings", "cases.json")
with open(CASES_FILE, encoding="utf-8") as f:
    CASES = json.load(f)

FROM_TEXT = {
    "decimal": decimal.Decimal,
    "date": datetime.date.fromisoformat,
    "timestamp": datetime.datetime.fromisoformat,
}


@pytest.fixture(scope="module")
def conn(tmp_path_factory):
    with connect(base_dir=tmp_path_factory.mktemp("bindings"), database="mydb") as c:
        yield c


def param(value):
    return FROM_TEXT[value["type"]](value["value"]) if isinstance(value, dict) else value


def plain(value):
    # JSON has no NaN and infinity, so the cases have their names
    if isinstance(value, float) and not math.isfinite(value):
        return "NaN" if math.isnan(value) else "Infinity" if value > 0 else "-Infinity"
    return value


def run_all(folder):
    with connect(base_dir=folder, database="mydb") as c:
        for case in CASES:
            params = [param(p) for p in case["params"]] if "params" in case else None
            try:
                c.query(case["query"], params, language=case.get("language"))
            except QueryError:
                pass


def test_every_case_is_in_the_query_history(tmp_path):
    # In a process of its own, since the library reads the environment only once
    env = dict(os.environ, WVLET_HOME=str(tmp_path), WVLET_HISTORY="on")
    subprocess.run([sys.executable, "-c",
                    f"from tests.test_binding_cases import run_all; run_all({str(tmp_path)!r})"],
                   env=env, check=True, timeout=120)
    with connect(base_dir=tmp_path) as c:
        c.query("import database 'history' as history")
        rows = c.query("from history.queries order by id select query, error_code").rows
    assert rows == [(c["query"], c.get("error", {}).get("statusCode")) for c in CASES]


@pytest.mark.parametrize("case", CASES, ids=[c["name"] for c in CASES])
def test_case(conn, case):
    params = [param(p) for p in case["params"]] if "params" in case else None
    language = case.get("language")
    expected_error = case.get("error")
    if expected_error is None:
        result = conn.query(case["query"], params, language=language)
        assert [list(c) for c in result.columns] == case["columns"]
        assert [[plain(v) for v in row] for row in result.rows] == case["rows"]
        return
    with pytest.raises(QueryError) as e:
        conn.query(case["query"], params, language=language)
    actual = {"statusCode": e.value.status_code, "line": e.value.line, "column": e.value.column}
    assert {k: actual[k] for k in expected_error} == expected_error
