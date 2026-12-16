#!/usr/bin/env bash
# Run the Python tests and keep their JUnit reports.
# Reads SPARK, BACKEND, PYTHON_VERSIONS and HAS_DAI_LICENSE.
# Usage: python_tests.sh unit|integration
set -uo pipefail

suite=$1
failed=0

run() {  # PYTHON_VERSION PROJECT TASK
  local python_bin results="$PWD/test-results/python-$1-$suite"
  python_bin=$(dirname "$(command -v "python$1")")
  mkdir -p "$results"
  echo "::group::Python $1, $2: $3"
  # The pipeline tests have their own task, so keep testPython from running them as well.
  PYTEST_ADDOPTS="--junitxml=$results/$2-$3.xml" ./gradlew ":sparkling-water-$2:$3" \
    "-Pspark=$SPARK" "-PbackendMode=$BACKEND" "-PpythonPath=$python_bin" -PtestMojoPipeline=false
  local status=$?
  echo "::endgroup::"
  if [ "$status" -ne 0 ]; then
    echo "::error::$3 ($2) failed on Python $1"
    failed=1
  fi
}

if [ "$suite" = unit ]; then
  for version in $PYTHON_VERSIONS; do
    for project in py py-scoring; do
      run "$version" "$project" testPython
      [ "$HAS_DAI_LICENSE" = true ] && run "$version" "$project" testPythonMojoPipeline
    done
  done
else
  newest=${PYTHON_VERSIONS##* }
  run "$newest" py integTestPython
  [ "$BACKEND" = external ] && run "$newest" py integTestPythonExternal
fi

exit "$failed"
