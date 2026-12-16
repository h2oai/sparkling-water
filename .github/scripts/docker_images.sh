#!/usr/bin/env bash
# Build the Docker images for one Spark version from an unpacked distribution, and push them if asked to.
# Reads PUSH. Usage: docker_images.sh DIST_DIR VERSION SPARK TAG...
set -euo pipefail

dist=$1 version=$2 spark=$3
shift 3

types=(scala external-backend python r)
# The last base images with the Python 3.7 and R that Spark 2.4 needs are gone.
[ "$spark" != 2.4 ] || types=(scala external-backend)

for type in "${types[@]}"; do
  echo "::group::$type image"
  "$dist/bin/build-kubernetes-images.sh" "$type"
  for tag in "$@"; do
    docker tag "sparkling-water-$type:$version" "h2oai/sparkling-water-$type:$tag"
    if [ "${PUSH:-false}" = true ]; then
      docker push --quiet "h2oai/sparkling-water-$type:$tag"
    fi
  done
  echo "::endgroup::"
done
docker images
