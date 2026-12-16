#!/usr/bin/env bash
# Copy a distribution to the release bucket and point "latest" at it.
# Usage: publish_s3.sh DIST_DIR SPARK VERSION S3_PATH
set -euo pipefail

root="s3://h2o-release/sparkling-water/spark-$2/$4"
aws s3 sync --only-show-errors "$1" "$root$3"

tmp=$(mktemp -d)
echo "$3" > "$tmp/latest"
cat > "$tmp/latest.html" <<HTML
<head>
<meta http-equiv="refresh" content="0; url=$3/index.html" />
</head>
HTML
aws s3 cp "$tmp/latest" "${root}latest"
aws s3 cp "$tmp/latest.html" "${root}latest.html"
aws s3 cp "$tmp/latest.html" "${root}index.html"
echo "Published ${root}$3" >> "$GITHUB_STEP_SUMMARY"
