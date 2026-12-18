#!/usr/bin/env bash
# Choose the Spark versions to build and what to test. Writes to GITHUB_OUTPUT.
# Reads EVENT, REF_NAME, PR_NUMBER, QUEUE_BASE and SPARK_INPUT.
set -euo pipefail

prop() { sed -n "s/^$1=//p" gradle.properties; }
json() { jq -Rc 'split(" ")' <<< "$1"; }

default=$(prop spark)
build=${SPARK_INPUT:-$(prop supportedSparkVersions)}

case "$EVENT:$REF_NAME" in
  pull_request:* | push:master | push:mm/refactoring) tests=quick ;;
  *) tests=full ;;
esac

changed=""
if [ "$EVENT" = pull_request ]; then
  changed=$(git diff --name-only HEAD^1 HEAD)
elif [ "$EVENT" = merge_group ]; then
  git fetch --quiet --depth 1 origin "$QUEUE_BASE"
  changed=$(git diff --name-only "$QUEUE_BASE" HEAD)
fi
if [ -n "$changed" ] && ! grep -qvE '\.(md|rst)$' <<< "$changed"; then
  tests=none
  build=$default
fi

# The label is read here, not from the event, so that re-running the workflow picks it up.
if [ "$EVENT" = pull_request ]; then
  labels=$(gh api "repos/$GITHUB_REPOSITORY/issues/$PR_NUMBER/labels" --jq '.[].name')
  if grep -qx full-ci <<< "$labels"; then
    tests=full
    build=$(prop supportedSparkVersions)
  fi
fi

[ "$tests" = full ] && test=$build || test=$default
{
  echo "tests=$tests"
  echo "default_spark=$default"
  echo "build_spark=$(json "$build")"
  echo "test_spark=$(json "$test")"
} | tee -a "$GITHUB_OUTPUT"

case "$tests" in
  quick) text="Quick tests on Spark $default with the internal backend." ;;
  full) text="Full tests on Spark $test with both backends." ;;
  none) text="Only text files changed, so no tests run." ;;
esac
echo "$text Builds: Spark $build." >> "$GITHUB_STEP_SUMMARY"
