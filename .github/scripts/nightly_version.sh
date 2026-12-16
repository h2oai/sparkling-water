#!/usr/bin/env bash
# Print the next nightly version for one Spark version, for example 3.46.0.6-1.14-3.5.
# Usage: nightly_version.sh SPARK S3_PATH
set -euo pipefail

version=$(sed -n 's/^version=//p' gradle.properties)
version=${version%-SNAPSHOT}
# The last one looks the same. Its number restarts when the version changes.
last=$(curl -fsSL --retry 3 "https://h2o-release.s3.amazonaws.com/sparkling-water/spark-$1/$2latest" 2> /dev/null || true)
number=1
if [[ "$last" == "$version."*"-$1" ]]; then
  last=${last#"$version."}
  number=$((${last%%-*} + 1))
fi
echo "$version.$number-$1"
