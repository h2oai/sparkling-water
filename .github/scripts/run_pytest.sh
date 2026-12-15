#!/usr/bin/env bash
# Run one Gradle pytest task and keep its JUnit report. Reads SPARK and BACKEND.
# Usage: run_pytest.sh PROJECT TASK
set -euo pipefail

mkdir -p pytest-results
export PYTEST_ADDOPTS="--junitxml=$PWD/pytest-results/$1-$2.xml"
# The pipeline tests have their own task, so keep testPython from running them as well.
./gradlew ":sparkling-water-$1:$2" "-Pspark=$SPARK" "-PbackendMode=$BACKEND" -PtestMojoPipeline=false
