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

from ai.h2o.sparkling.SparkVersionSupport import Deprecated, STATUSES, SUPPORTED, Unsupported, status, warning

statuses = {"3.0": Unsupported("3.48.0.1-1"), "3.1": Deprecated("3.50.0.1-1")}


def testSparkMinorThatIsNotListedIsSupported():
    assert status("3.5", statuses) == SUPPORTED
    assert warning("3.5.1", SUPPORTED) is None


def testDeprecatedSparkMinorWarnsWithRemovalRelease():
    assert warning("3.1.2", status("3.1", statuses)) == \
        "PySpark 3.1.2 is deprecated and the support will be removed in the Sparkling Water version 3.50.0.1-1."


def testUnsupportedSparkMinorWarnsWithFirstReleaseWithoutSupport():
    assert warning("3.0.3", status("3.0", statuses)) == \
        "PySpark 3.0.3 is unsupported since the Sparkling Water version 3.48.0.1-1."


def testNoSparkMinorIsDeprecatedOrUnsupportedInThisRelease():
    assert STATUSES == {}
