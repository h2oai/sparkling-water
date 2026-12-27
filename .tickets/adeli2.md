---
id: adeli2
status: open
type: task
effort: normal
created: 2026-12-16T04:33:44Z
---
# R.4g Publish 3.46.0.11-1 and verify

Step R.4g. Run the release job with publishing on. Then verify: artifacts on Maven Central (after the Portal release), PyPI (`h2o_pysparkling_3.5`, `h2o_pysparkling_scoring_3.5`), S3 (`sparkling-water/spark-3.5/3.46.0.11-1-3.5/` and `latest`), tag `RELEASE-3.46.0.11-1` and a GitHub release with the changelog (`releaseOnGithub` only tags); `ci/databricksTests/run_local.sh` with the defaults switched to 3.46.0.11-1 and the 0.2c Databricks scoring check pass on the published artifacts.

## Note 2026-12-16T21:08:11Z

Before tagging: replace '(unreleased)' in doc/CHANGELOG.rst v3.46.0.11-1 with the release date (the release job no longer edits the changelog, R.4a).