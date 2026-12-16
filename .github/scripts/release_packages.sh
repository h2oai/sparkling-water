#!/usr/bin/env bash
# Build the PyPI, Conda and Maven Central packages from a finished "gradlew dist", and check them.
# Reads SPARK, VERSION and BRANCH_NAME. Writes to packages/.
set -euo pipefail

out="$PWD/packages"
mkdir -p "$out/pypi" "$out/conda"

pip install --quiet build twine
for project in py py-scoring; do
  python -m build --sdist --outdir "$out/pypi" "$project/build/pkg"
done
twine check --strict "$out"/pypi/*
for file in "$out"/pypi/*; do
  tar -tzf "$file" | grep '\.jar$' || { echo "::error::$file has no jar"; exit 1; }
done

"$CONDA/bin/conda" create --yes --quiet --prefix "$RUNNER_TEMP/conda-build" \
  --override-channels --channel conda-forge conda-build
for project in py py-scoring; do
  "$RUNNER_TEMP/conda-build/bin/conda-build" --override-channels --channel conda-forge \
    --no-anaconda-upload --output-folder "$RUNNER_TEMP/conda-out" "$project/build/conda"/*
done
cp "$RUNNER_TEMP"/conda-out/noarch/*.{conda,tar.bz2} "$out/conda/" 2> /dev/null || true
mkdir -p dist/build/dist/py/conda/noarch
cp "$out"/conda/* dist/build/dist/py/conda/noarch/

# Maven Central wants a signature and checksums for each file, and no maven-metadata.xml.
cd dist/build/dist/maven/repo
find . -name '*.jar' -o -name '*.pom' -o -name '*.module' | while read -r file; do
  for suffix in asc md5 sha1; do
    [ -s "$file.$suffix" ] || { echo "::error::$file.$suffix is missing"; exit 1; }
  done
done
zip -qr "$out/maven-central-$VERSION.zip" . -x '*/maven-metadata.xml*'
cd - > /dev/null

./gradlew -q s3path "-Pspark=$SPARK" "-Pversion=$VERSION" > "$out/s3path"
ls -lR "$out"
