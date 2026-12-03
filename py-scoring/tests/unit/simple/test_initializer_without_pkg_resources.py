#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

"""The initializer must work without pkg_resources.

Recent setuptools releases no longer ship pkg_resources, and an environment
may have no setuptools at all.
"""

import os
import sys
import types

import pytest
from ai.h2o.sparkling.BackingJar import BackingJar
from ai.h2o.sparkling.Initializer import Initializer


@pytest.fixture
def no_pkg_resources(monkeypatch):
    """Makes `import pkg_resources` fail even when setuptools provides it."""
    monkeypatch.setitem(sys.modules, "pkg_resources", None)


def test_jar_of_unpacked_package_is_found_without_pkg_resources(
    no_pkg_resources, monkeypatch, tmp_path
):
    package_dir = tmp_path / "sparkling_water"
    package_dir.mkdir()
    init_file = package_dir / "__init__.py"
    init_file.write_text("")
    jar = package_dir / BackingJar.getName()
    jar.write_bytes(b"")
    package = types.ModuleType("sparkling_water")
    package.__file__ = str(init_file)
    monkeypatch.setitem(sys.modules, "sparkling_water", package)

    found = Initializer._Initializer__get_sw_jar(None)

    assert found == os.path.abspath(str(jar))


def test_dbc_connect_is_not_detected_when_not_installed(no_pkg_resources):
    assert Initializer.isRunningViaDBCConnect() is False


def test_dbc_connect_is_detected_from_installed_distribution(
    no_pkg_resources, monkeypatch, tmp_path
):
    dist_info = tmp_path / "databricks_connect-16.4.0.dist-info"
    dist_info.mkdir()
    (dist_info / "METADATA").write_text(
        "Metadata-Version: 2.1\nName: databricks-connect\nVersion: 16.4.0\n"
    )
    # Not monkeypatch.syspath_prepend: in pytest 6 it imports pkg_resources.
    monkeypatch.setattr(sys, "path", [str(tmp_path)] + sys.path)

    assert Initializer.isRunningViaDBCConnect() is True
