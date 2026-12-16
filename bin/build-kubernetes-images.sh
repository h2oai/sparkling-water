#!/usr/bin/env bash

if [[ "$#" -ne 1 ]] || [[ "$1" != "scala" && "$1" != "python" && "$1" != "r"  && "$1" != "external-backend" ]]; then
  echo "This script expects exactly one argument which specifies type of image to be build."
  echo "The possible values are: scala, r, python, external-backend"
  exit 1
fi

set -e # fail on error

# Current dir
TOPDIR=$(cd "$(dirname "$0")/.." || exit; pwd)

source "$TOPDIR/bin/sparkling-env.sh"

# Verify there is Spark installation
checkSparkHome
# Verify if correct Spark version is used
checkSparkVersion

echo "Creating Working Directory"
WORKDIR=$(mktemp -d)
echo "Working directory created: $WORKDIR"
K8DIR="$TOPDIR/kubernetes"

if [ "$H2O_NAME" = "master" ]; then
  H2O_RELEASE="master/$H2O_BUILD"
else
  H2O_RELEASE="rel-$H2O_NAME/$H2O_BUILD"
fi
H2O_URL="https://h2o-release.s3.amazonaws.com/h2o/$H2O_RELEASE"

if [ "$1" = "external-backend" ]; then
  cp "$K8DIR/Dockerfile-External-backend" "$WORKDIR"
  echo "Building Docker Image for External Backend ..."
  cp "$TOPDIR/jars/sparkling-water-assembly-extensions_$SCALA_VERSION-$VERSION-all.jar" "$WORKDIR"
  # Builds against a local H2O have the name bleeding_edge. Nightly builds use an H2O that has no image of its own.
  if [ "${H2O_NAME}" = "bleeding_edge" ]; then
    cp "$H2O_HOME/build/h2o.jar" "$WORKDIR/h2o.jar"
  elif grep -q "h2o.jar /opt" "$WORKDIR/Dockerfile-External-backend"; then
    curl -fsSL --retry 5 "$H2O_URL/Rjar/h2o.jar" --output "$WORKDIR/h2o.jar"
  fi
  docker build -t "sparkling-water-external-backend:$VERSION" -f "$WORKDIR/Dockerfile-External-backend" "$WORKDIR"
  rm -rf "$WORKDIR"
  echo "Done!"
  exit 0
fi

# Spark's own Dockerfiles start from openjdk images, which are no longer on Docker Hub, or from Java 17, which
# Sparkling Water doesn't support. They also install Python 2 and an R that only exists for Debian 10.
if [ "$SPARK_MAJOR_VERSION" = "2.4" ]; then
  JAVA_IMAGE="eclipse-temurin:8-jre-focal"
else
  JAVA_IMAGE="eclipse-temurin:11-jre-jammy"
fi

function buildSparkImage() {
  sed -E \
    -e "s/^FROM (openjdk|eclipse-temurin):.*/FROM ${JAVA_IMAGE//\//\\/}/" \
    -e "s/apt install -y python python-pip/true/" \
    -e "s/rm -r \//rm -rf \//" \
    -e "/buster-cran35\/|install -y gnupg|apt-key adv/d" \
    -e "s/ -t buster-cran35//" \
    "$SPARK_HOME/kubernetes/dockerfiles/spark/$2" > "$WORKDIR/Dockerfile-$1"
  docker build --build-arg "base_img=spark:$INSTALLED_SPARK_FULL_VERSION" \
    -t "$1:$INSTALLED_SPARK_FULL_VERSION" -f "$WORKDIR/Dockerfile-$1" "$SPARK_HOME"
}

buildSparkImage spark Dockerfile

if [ "$1" = "scala" ]; then
  cp "$K8DIR/Dockerfile-Scala" "$WORKDIR"
  echo "Building Docker Image for Sparkling Water(Scala) ..."
  cp "$FAT_JAR_FILE" "$WORKDIR"
  cp -R "$TOPDIR/kubernetes/scala/" "$WORKDIR/scala"
  docker build --build-arg "spark_version=$INSTALLED_SPARK_FULL_VERSION" -t "sparkling-water-scala:$VERSION" -f "$WORKDIR/Dockerfile-Scala" "$WORKDIR"
  echo "Done!"
fi

if [ "$1" = "python" ]; then
  buildSparkImage spark-py bindings/python/Dockerfile
  cp "$K8DIR/Dockerfile-Python" "$WORKDIR"
  echo "Building Docker Image for PySparkling(Python) ..."
  cp "$PY_ZIP_FILE" "$WORKDIR"
  cp -R "$TOPDIR/kubernetes/python/" "$WORKDIR/python"
  docker build --build-arg "spark_version=$INSTALLED_SPARK_FULL_VERSION" -t "sparkling-water-python:$VERSION" -f "$WORKDIR/Dockerfile-Python" "$WORKDIR"
  echo "Done!"
fi

if [ "$1" = "r" ]; then
  buildSparkImage spark-r bindings/R/Dockerfile
  cp "$K8DIR/Dockerfile-R" "$WORKDIR"
  echo "Building Docker Image for RSparkling(R) ..."
  cp "$TOPDIR/rsparkling_$VERSION.tar.gz" "$WORKDIR"
  if [ "${H2O_NAME}" = "bleeding_edge" ]; then
    cp "$H2O_HOME/h2o-r/h2o_${H2O_VERSION}.99999.tar.gz" "$WORKDIR/h2o.tar.gz"
  else
    curl -fsSL --retry 5 "$H2O_URL/R/src/contrib/h2o_${H2O_VERSION}.${H2O_BUILD}.tar.gz" --output "$WORKDIR/h2o.tar.gz"
  fi
  cp "$FAT_JAR_FILE" "$WORKDIR"
  cp -R "$TOPDIR/kubernetes/r/" "$WORKDIR/r"
  docker build --build-arg "spark_version=$INSTALLED_SPARK_FULL_VERSION" -t "sparkling-water-r:$VERSION" -f "$WORKDIR/Dockerfile-R" "$WORKDIR"
  echo "Done!"
fi

echo "Cleaning up temporary directories"
rm -rf "$WORKDIR"

echo "All done! You can find your images by running: docker images"
