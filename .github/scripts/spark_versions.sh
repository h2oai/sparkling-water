#!/usr/bin/env bash
# Print the Spark versions from SINCE on as a JSON list.
# Usage: spark_versions.sh "VERSION VERSION..." SINCE
set -euo pipefail

for version in $1; do
  if [ "$(printf '%s\n' "$2" "$version" | sort -V | head -n 1)" = "$2" ]; then
    echo "$version"
  fi
done | jq -Rnc '[inputs]'
