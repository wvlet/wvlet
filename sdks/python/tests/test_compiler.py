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
from importlib import metadata

import pytest

import wvlet
from wvlet import compile as wvlet_compile
from wvlet._native import load_error, native_lib
from wvlet.compiler import CompilationError, WvletCompiler

if native_lib is None and not os.environ.get("WVLET_REQUIRE_NATIVE"):
    pytest.skip(f"native library unavailable: {load_error}", allow_module_level=True)


def test_compile():
    for sql in (WvletCompiler().compile("select 1 as num"), wvlet_compile("select 1 as num")):
        assert "select 1 as num" in sql.lower()


def test_unknown_target():
    with pytest.raises(CompilationError, match="Unknown target 'trnio'"):
        WvletCompiler(target="trnio").compile("select 1")


def test_target_of_a_call_wins():
    compiler = WvletCompiler(target="trino")
    query = "select [1, 2] as a"
    assert "ARRAY[1, 2]" in compiler.compile(query)
    assert "ARRAY" not in compiler.compile(query, target="duckdb")


def test_definitions_compile_to_no_sql():
    assert WvletCompiler().compile("model m = {\n  from [[1]] as t(a)\n}") == ""


def test_sql_with_a_nul_character_is_whole():
    sql = WvletCompiler().compile("select 'a\0b' as x, 2 as y")
    assert "a\0b" in sql and "2 as y" in sql


def test_errors_tell_what_is_wrong_and_where():
    with pytest.raises(CompilationError) as e:
        WvletCompiler().compile("from [[1]] as t(a)\nselect a a a")
    assert e.value.message and str(e.value) == e.value.message
    assert e.value.message != "Failed to compile query"
    assert (e.value.line, e.value.column) == (2, 10)


def test_version():
    try:
        installed = metadata.version("wvlet")
    except metadata.PackageNotFoundError:
        installed = "0+unknown"
    assert wvlet.__version__ == installed
