#!/usr/bin/env bash
# Commit and tag the release, then set the next version. Pushes unless DRY_RUN is true.
# Reads VERSION, NEXT, DRY_RUN and BRANCH_NAME.
set -euo pipefail

git config user.name "github-actions[bot]"
git config user.email "41898282+github-actions[bot]@users.noreply.github.com"

set_version() {
  sed -i "s/^version=.*/version=$1/" gradle.properties
  git commit -m "$2" gradle.properties
}
set_version "$VERSION" ":tada: Release $VERSION"
git tag -a "RELEASE-$VERSION" -m "Release $VERSION"
set_version "$NEXT" "Set the next version to $NEXT"
git log --patch --decorate -2

if [ "$DRY_RUN" = true ]; then
  echo "Dry run, so nothing is pushed."
else
  git push --atomic origin "HEAD:refs/heads/$BRANCH_NAME" "RELEASE-$VERSION"
fi
