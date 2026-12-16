#!/usr/bin/env bash
# Find the published H2O build to test against and decide what the nightly run does.
# Reads EVENT, H2O_BRANCH, SPARK_INPUT, PUBLISH_INPUT, HAS_S3 and HAS_DOCKER.
set -euo pipefail

prop() { sed -n "s/^$1=//p" gradle.properties; }
releases=https://h2o-release.s3.amazonaws.com/h2o
day_ago=$(date -d '25 hours ago' +%s)

branch=${H2O_BRANCH:-$(prop testH2OBranch)}
branch=${branch//\//-}
build=""
[ -n "${H2O_BRANCH:-}" ] || build=$(prop testH2OBuild)
[ -n "$build" ] || build=$(curl -fsSL --retry 5 "$releases/$branch/latest")
version=$(curl -fsSL --retry 5 "$releases/$branch/$build/buildinfo.json" | jq -r .project_version)

run=true
if [ "$EVENT" = schedule ]; then
  published=$(curl -fsSIL --retry 5 "$releases/$branch/$build/buildinfo.json" | tr -d '\r' | sed -n 's/^[Ll]ast-[Mm]odified: //p')
  if [ "$(date -d "$published" +%s)" -lt "$day_ago" ] && [ "$(git log -1 --format=%ct)" -lt "$day_ago" ]; then
    run=false
    echo "::notice::H2O $version and this branch haven't changed since yesterday, so there's nothing to test."
  fi
fi

backends='["internal", "external"]'
if ! curl -fsSI -o /dev/null "$releases/$branch/$build/h2o-$version-cdh6.3.zip"; then
  backends='["internal"]'
  echo "::notice::H2O $version has no Hadoop driver, so only the internal backend is tested."
fi

publish=false
if [ "$EVENT" = schedule ] || [ "$PUBLISH_INPUT" = true ]; then
  if [ "$HAS_S3" = true ] && [ "$HAS_DOCKER" = true ]; then
    publish=true
  else
    echo "::notice::The nightly build isn't published, because its secrets are missing. See .github/workflows/README.md."
  fi
fi

spark=${SPARK_INPUT:-$(prop supportedSparkVersions)}
[ "$EVENT" != pull_request ] || spark=$(prop spark)
{
  echo "run=$run"
  echo "h2o=$branch/$build"
  echo "h2o_version=$version"
  echo "backends=$backends"
  echo "publish=$publish"
  echo "spark=$(bash .github/scripts/spark_versions.sh "$spark" 0)"
} | tee -a "$GITHUB_OUTPUT"
