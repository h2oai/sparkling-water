---
id: novup7
status: open
type: task
effort: normal
created: 2026-12-12T00:04:13Z
---
# R.4 Release 3.46.0.11-1 (Spark 3.5)

Step R.4 of design/RENOVATION_PLAN.md (Release track). First release from `mm/refactoring`.

- `version=3.46.0.11-1-SNAPSHOT` in `gradle.properties` (today a stale `3.46.0.2-1-SNAPSHOT`; release bumps lived only
  on `rel-3.46`).
- `doc/CHANGELOG.rst` entry: H2O-3 3.46.0.11, MOJO2 2.9.3, PySparkling import fix, Spark 3.5 only (2.3–3.4 dropped,
  ADR-002; users keep the 3.46.0.6-1 artifacts).
- Cut `rel-3.46.0.11` from `mm/refactoring` (the release plugin requires `rel-3.*`; its version commits and the
  `RELEASE-3.46.0.11-1` tag stay on that branch, never on `mm/refactoring`). Port `d2077ccf8` (remove failing apt
  repos) from `rel-3.46` if the release image still needs it: it is the only `rel-3.46` change missing here.
- `ci/Jenkinsfile-release` with `releaseFor=3.5`, `wasH2OUpgraded=true`; dry run first with every publish flag off,
  because the release infrastructure has not run since 2024-11.

Verify: artifacts on Maven Central, PyPI (`h2o_pysparkling_3.5`, `h2o_pysparkling_scoring_3.5`), S3 and GitHub; the 0.2
scoring runner (`ci/databricksTests/scoring/run_local.sh`) and the 0.2c Databricks scoring check pass on the released
artifacts.

Done = the Verify condition holds; then tk note + tk close.

## Note 2026-12-12T01:10:41Z

From R.2: S3 has no Hadoop driver zips for 3.46.0.12 (h2o-release/h2o/rel-3.46.0/12/h2o-3.46.0.12-<dist>.zip return 403 for cdh6.3, hdp3.1, cdp7.2, mapr6.1, iop4.2; all exist for 3.46.0.6), although buildinfo.json still lists 28 distributions. So external backend automatic mode on YARN (h2odriver via bin/get-h2o-driver.sh / downloadH2ODriverJar) has no drivers for this release; the standalone Rjar/h2o.jar, the release zip, the Python wheel and the R package exist. Changelog must state it, and the generated driver list (dist/build.gradle SUBST_H2O_DRIVERS_LIST, doc) should not advertise drivers that cannot be downloaded; Jenkins release stages that download drivers (sparklingWaterPipeline.groovy downloadH2ODriverJar) may fail.

## Note 2026-12-12T03:16:20Z

Superseded by the switch to 3.46.0.11 (user decision 2026-12-11): all 28 Hadoop driver zips listed in buildinfo.json exist for 3.46.0.11 (and 3.46.0.6), so the driver gap in the previous note does not apply. hdp3.1 is not an H2O distribution name (my probe was wrong).