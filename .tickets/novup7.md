---
id: novup7
status: open
type: task
effort: normal
created: 2026-12-12T00:04:13Z
---
# R.4 Release 3.46.0.12-1 (Spark 3.5)

Step R.4 of design/RENOVATION_PLAN.md (Release track). First release from `mm/refactoring`.

- `version=3.46.0.12-1-SNAPSHOT` in `gradle.properties` (today a stale `3.46.0.2-1-SNAPSHOT`; release bumps lived only
  on `rel-3.46`).
- `doc/CHANGELOG.rst` entry: H2O-3 3.46.0.12, MOJO2 2.9.3, PySparkling import fix, Spark 3.5 only (2.3–3.4 dropped,
  ADR-002; users keep the 3.46.0.6-1 artifacts).
- Cut `rel-3.46.0.12` from `mm/refactoring` (the release plugin requires `rel-3.*`; its version commits and the
  `RELEASE-3.46.0.12-1` tag stay on that branch, never on `mm/refactoring`). Port `d2077ccf8` (remove failing apt
  repos) from `rel-3.46` if the release image still needs it: it is the only `rel-3.46` change missing here.
- `ci/Jenkinsfile-release` with `releaseFor=3.5`, `wasH2OUpgraded=true`; dry run first with every publish flag off,
  because the release infrastructure has not run since 2024-11.

Verify: artifacts on Maven Central, PyPI (`h2o_pysparkling_3.5`, `h2o_pysparkling_scoring_3.5`), S3 and GitHub; the 0.2
scoring runner (`ci/databricksTests/scoring/run_local.sh`) and the 0.2c Databricks scoring check pass on the released
artifacts.

Done = the Verify condition holds; then tk note + tk close.