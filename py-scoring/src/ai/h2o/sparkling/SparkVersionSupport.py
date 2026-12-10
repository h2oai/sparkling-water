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

"""
Runtime support status of Spark minor versions, reported when PySparkling starts.

Invariant: a Spark minor has exactly one status; minors not listed in STATUSES are supported.
The same table lives in core `ai.h2o.sparkling.SparkVersionSupport`; keep both in sync.
"""

from collections import namedtuple

SUPPORTED = None
Deprecated = namedtuple("Deprecated", ["removedInSWVersion"])
Unsupported = namedtuple("Unsupported", ["sinceSWVersion"])

# Spark minor (e.g. "3.0") -> Deprecated(...) or Unsupported(...). Add an entry to deprecate or drop a Spark minor.
STATUSES = {}


def status(sparkMajorMinorVersion, statuses=STATUSES):
    return statuses.get(sparkMajorMinorVersion, SUPPORTED)


def warning(pySparkVersion, sparkStatus):
    if isinstance(sparkStatus, Deprecated):
        return "PySpark {} is deprecated and the support will be removed in the Sparkling Water version {}.".format(
            pySparkVersion, sparkStatus.removedInSWVersion)
    if isinstance(sparkStatus, Unsupported):
        return "PySpark {} is unsupported since the Sparkling Water version {}.".format(
            pySparkVersion, sparkStatus.sinceSWVersion)
    return None
