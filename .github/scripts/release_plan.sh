#!/usr/bin/env bash
# Work out the release version and check that everything needed to publish is there.
# Reads DRY_RUN, SPARK_INPUT, H2O_UPGRADED, and one PUBLISH_x and HAS_x pair for each target.
set -euo pipefail

prop() { sed -n "s/^$1=//p" gradle.properties; }
json() { jq -Rc 'split(" ")' <<< "$1"; }

snapshot=$(prop version)
version=${snapshot%-SNAPSHOT}
h2o=${version%-*}
patch=${version##*-}
if [ "$H2O_UPGRADED" = true ]; then
  next="${h2o%.*}.$((${h2o##*.} + 1))-1-SNAPSHOT"
else
  next="$h2o-$((patch + 1))-SNAPSHOT"
fi

spark=${SPARK_INPUT:-$(prop supportedSparkVersions)}
docker_spark=$(bash .github/scripts/spark_versions.sh "$spark" "$(prop kubernetesSupportSinceSpark)")

level=error
[ "$DRY_RUN" = true ] && level=notice
problems=0
problem() { echo "::$level::$1"; problems=$((problems + 1)); }

# PyPI needs no secrets.
for target in MAVEN S3 CONDA DOCKER; do
  publish="PUBLISH_$target" has="HAS_$target"
  if [ "${!publish}" = true ] && [ "${!has}" != true ]; then
    problem "The $target secrets are missing. See .github/workflows/README.md."
  fi
done
if ! [[ "$GITHUB_REF" =~ ^refs/heads/rel-3\. ]]; then
  problem "Releases are made from rel-3.* branches, not from $GITHUB_REF_NAME."
fi
if [ "$PUBLISH_GITHUB" = true ] && git ls-remote --exit-code --tags origin "RELEASE-$version" > /dev/null; then
  problem "The tag RELEASE-$version already exists."
fi
[ "$DRY_RUN" = true ] || [ "$problems" -eq 0 ] || exit 1

{
  echo "version=$version"
  echo "next=$next"
  echo "spark=$(json "$spark")"
  echo "docker_spark=$docker_spark"
} | tee -a "$GITHUB_OUTPUT"
echo "Sparkling Water $version for Spark $spark. Next version: $next. Dry run: $DRY_RUN." >> "$GITHUB_STEP_SUMMARY"
