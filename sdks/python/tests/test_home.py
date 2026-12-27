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

import pytest
from wvlet.compiler import default_wvlet_home


def test_home_is_wvlet_home(monkeypatch, tmp_path):
    monkeypatch.setenv("WVLET_HOME", str(tmp_path))
    assert default_wvlet_home() == str(tmp_path)


@pytest.mark.parametrize("value", [None, "", " "])
def test_home_without_a_value(monkeypatch, value):
    if value is None:
        monkeypatch.delenv("WVLET_HOME", raising=False)
    else:
        monkeypatch.setenv("WVLET_HOME", value)
    assert default_wvlet_home() == os.path.join(os.path.expanduser("~"), ".wvlet")


def test_relative_home_fails(monkeypatch):
    monkeypatch.setenv("WVLET_HOME", "conf")
    with pytest.raises(ValueError, match="absolute path"):
        default_wvlet_home()
