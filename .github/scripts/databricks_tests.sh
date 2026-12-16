#!/usr/bin/env bash
# Run the Scala, Python and R notebooks on Databricks. Each one gets its own cluster, which Databricks removes.
# Reads SPARK, NODE_TYPE and DRY_RUN, and for a real run DATABRICKS_HOST and DATABRICKS_TOKEN.
set -euo pipefail

spark_prop() { sed -n "s/^$1=//p" "gradle-spark$SPARK.properties"; }
prop() { sed -n "s/^$1=//p" gradle.properties; }
only() { [ "$#" -eq 1 ] && [ -f "$1" ] && echo "$1"; }

jar=$(only assembly/build/libs/sparkling-water-assembly_*-all.jar)
wheel=$(only packages/*.whl)
r_package=$(only r/build/rsparkling_*.tar.gz)
h2o="$(prop h2oMajorVersion).$(prop h2oBuild)"
h2o_package="h2o_$h2o.tar.gz"

files="FileStore/sparkling-water-ci/$GITHUB_RUN_ID-$GITHUB_RUN_ATTEMPT-$SPARK"
notebooks="/Shared/sparkling-water-ci/$GITHUB_RUN_ID-$GITHUB_RUN_ATTEMPT-$SPARK"

work=$(mktemp -d)
cp .github/scripts/databricks/test.{scala,py} "$work/"
sed -e "s|SUBST_H2O_PATH|/dbfs/$files/$h2o_package|" \
  -e "s|SUBST_RSPARKLING_PATH|/dbfs/$files/$(basename "$r_package")|" \
  .github/scripts/databricks/test.r > "$work/test.r"

jq -n --arg name "Sparkling Water tests, Spark $SPARK" --arg runtime "$(spark_prop databricksVersion)" \
  --arg node "$NODE_TYPE" --arg notebooks "$notebooks" \
  --arg jar "dbfs:/$files/$(basename "$jar")" --arg whl "dbfs:/$files/$(basename "$wheel")" '
  {
    run_name: $name,
    timeout_seconds: 7200,
    tasks: [("r", "scala", "python") | {
      task_key: .,
      timeout_seconds: 3600,
      notebook_task: {notebook_path: "\($notebooks)/test-\(.)"},
      libraries: [{jar: $jar}, {whl: $whl}],
      new_cluster: {
        spark_version: $runtime,
        node_type_id: $node,
        num_workers: 3,
        aws_attributes: {
          first_on_demand: 4,
          availability: "SPOT_WITH_FALLBACK",
          ebs_volume_type: "GENERAL_PURPOSE_SSD",
          ebs_volume_count: 3,
          ebs_volume_size: 100
        }
      }
    }]
  }' | tee "$work/run.json"

if [ "$DRY_RUN" = true ]; then
  echo "Dry run, so nothing is sent to Databricks."
  exit 0
fi

cleanup() {
  databricks fs rm --recursive "dbfs:/$files" || true
  databricks workspace delete --recursive "$notebooks" || true
}
trap cleanup EXIT

curl -fsSL --retry 5 --output "$work/$h2o_package" \
  "https://h2o-release.s3.amazonaws.com/h2o/rel-$(prop h2oMajorName)/$(prop h2oBuild)/R/src/contrib/$h2o_package"
databricks fs mkdirs "dbfs:/$files"
for file in "$jar" "$wheel" "$r_package" "$work/$h2o_package"; do
  databricks fs cp "$file" "dbfs:/$files/"
done

databricks workspace mkdirs "$notebooks"
for test in r:R:test.r scala:SCALA:test.scala python:PYTHON:test.py; do
  IFS=: read -r name language file <<< "$test"
  databricks workspace import "$notebooks/test-$name" --language "$language" --format SOURCE --file "$work/$file"
done

# Waits for the run and fails if a notebook fails.
databricks jobs submit --timeout 130m --json "@$work/run.json"
