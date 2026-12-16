#!/usr/bin/env bash
# Point gradle.properties at a published H2O build.
# Usage: use_h2o.sh BRANCH/BUILD, for example rel-3.46.0/12 or master/7607
set -euo pipefail

branch=${1%/*} build=${1##*/}
info="https://h2o-release.s3.amazonaws.com/h2o/$1/buildinfo.json"
version=$(curl -fsSL --retry 5 "$info" | jq -r .project_version)

sed -i \
  -e "s/^h2oMajorName=.*/h2oMajorName=${branch#rel-}/" \
  -e "s/^h2oMajorVersion=.*/h2oMajorVersion=${version%.*}/" \
  -e "s/^h2oBuild=.*/h2oBuild=$build/" gradle.properties
grep '^h2o' gradle.properties
