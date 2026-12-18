#!/usr/bin/env bash

# Current dir
TOPDIR=$(cd "$(dirname "$0")/.."; pwd)

source "$TOPDIR/bin/sparkling-env.sh"

echoerr() { echo "$@" 1>&2; }

if [ ! $# -eq 1 ]; then
cat <<EOF
Download H2O driver for external H2O backend mode of Sparkling Water.

 $0 <HADOOP_VERSION>

 Parameters:
    HADOOP_VERSION - Hadoop version (e.g., hdp2.1) or "standalone" - see list below

 Hadoop distributions supported by H2O:
    ${AVAILABLE_H2O_DRIVERS}

EOF
exit
fi

if ! [[ " ${AVAILABLE_H2O_DRIVERS} " =~ " ${1} " ]]; then
cat <<EOF

 ${1} is not supported Hadoop distribution.

 Hadoop distributions supported by H2O:
    ${AVAILABLE_H2O_DRIVERS}

EOF
exit
fi

if [ "$1" == "standalone" ]; then
    hadoop_version=""
else
    hadoop_version="-${1}"
fi
checkH2OReleaseUrl
DRIVER_VERSION="$H2O_VERSION.$H2O_BUILD${hadoop_version}"
h2odriver_dist_url="${H2O_RELEASE_LOCATION}/h2o-${DRIVER_VERSION}.zip"

output_file="h2odriver-${DRIVER_VERSION}"
WORKDIR=$(mktemp -d)
output_zip_file="$WORKDIR/${output_file}.zip"
fail() { echoerr "$@"; rm -rf "$WORKDIR"; exit 1; }

echoerr
echoerr "Getting H2O driver distribution from ${h2odriver_dist_url} ..."
curl -f -o "$output_zip_file" --progress-bar "$h2odriver_dist_url" || fail "Could not download $h2odriver_dist_url"
echoerr && echoerr "H2O driver distribution saved into: ${output_zip_file}"

echoerr "Unzipping H2O driver distribution and extracting H2O driver jar ..."
unzip -q "${output_zip_file}" -d "$WORKDIR" || fail "Could not unzip ${output_zip_file}"
if [ "$1" == "standalone" ]; then
    cp "$WORKDIR/h2o-${DRIVER_VERSION}/h2o.jar" "${output_file}.jar" || fail "No h2o.jar in ${h2odriver_dist_url}"
else
    cp "$WORKDIR/h2o-${DRIVER_VERSION}/h2odriver.jar" "${output_file}.jar" || fail "No h2odriver.jar in ${h2odriver_dist_url}"
fi

echoerr "Removing temporary directory ${WORKDIR} ..."
rm -rf "$WORKDIR"

echoerr "H2O driver is available at $(pwd)/${output_file}.jar"
echoerr
echo "$(pwd)/${output_file}.jar"
