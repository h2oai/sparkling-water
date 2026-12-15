---
id: isomu1
status: open
type: chore
effort: normal
created: 2026-12-12T00:04:13Z
---
# R.6 H2O-3 Secure 3.48.0.1

Step R.6 of design/RENOVATION_PLAN.md (Release track). Per ADR-006 (R.5).

Swap the H2O-3 dependency to Secure 3.48.0.1 behind `h2oMajorVersion`/`h2oBuild` (plus the repository and credentials
ADR-006 sets); Python wheel and R package sources; `generateApi` diff reviewed for 3.46 → 3.48 parameter changes.

Verify: as R.2 on the Secure build, plus the 0.3 Databricks training suite on DBR 16.4 LTS.

Done = the Verify condition holds; then tk note + tk close.

## Note 2026-12-15T00:08:57Z

2026-12-14 (Steve): trial run of this step, ahead of ADR-006, to find out what it costs. Local branch, not pushed; I can open it as a draft PR if useful.

Base: `mm/refactoring` at 5b1cbc721, against the licence build of Secure 3.48.0.1 published to a local Maven repository.

Changes, four files:
- `gradle.properties`: `h2oMajorVersion=3.48.0`, `h2oMajorName=3.48.0`, `h2oBuild=1`.
- `build.gradle`: one extra repository for group `ai.h2o` (stand-in for whatever ADR-006 sets).
- `api-generation/.../IgnoredOutputs.scala`: `generateApi` fails with `MatchError: ModelMetricsBaseV3`. 3.48 adds the GLM output `cross_validation_metrics_unrestricted_model`. The trial ignores the type; this step has to decide whether to expose it.
- `py/build.gradle`: new wheel name and release path (see kamyu6).

`generateApi` diff against 3.46.0.6: GLM only. Parameters `controlVariables`, `removeOffsetEffects`; outputs `scoring_history_unrestricted_model`, `cross_validation_metrics_summary_unrestricted_model`.

Verification, Linux x86-64, JDK 11, Spark 3.5.10, licence through `H2O_LICENSE_FILE`. Baseline is unchanged `mm/refactoring` (3.46.0.11) on the same machine.

| Module | Secure 3.48.0.1 | 3.46.0.11, same machine |
|---|---|---|
| utils | 35 tests, 0 failures | not run |
| extensions | 6 tests, 0 failures | not run |
| scoring | 69 tests, 12 failures | 69 tests, the same 12 failures |
| ml | 338 tests, 4 failures, 1 skipped | 338 tests, the same 4 failures, 1 skipped |
| core | 215 tests, 0 failures | 215 tests, 0 failures |
| py-scoring | 24 passed | not run |
| py | 262 passed, 1 skipped | not run |

The 16 failures are not from Secure (see below). XGBoost passes on both.

Without a licence: scoring 42 of 69 fail (40 `LicenseException`, 2 the fixture failures); `H2OGLMTestSuite` + `H2OTargetEncoderBinomialTestSuite` 21 of 28 fail, all `LicenseException`.

Spark on Kubernetes (single-node k3s, cluster mode, 3 executor pods, internal backend, Python 3.11, PySparkling in the image, licence as a secret mounted at `/license`): H2O cluster 3 of 3; GBM, GLM and XGBoost train and score. No licence: the cluster still forms, training fails with `LicenseException`. Licence on the driver only: training passes, scoring fails on the executors.

Not run: the 0.3 Databricks training suite on DBR 16.4 LTS (this step's Verify condition), the external backend, a multi-node cluster, R.

Found on the way, both on 3.46.0.11 too, both candidates for tickets:
- Stored-prediction fixtures depend on the CPU architecture. `CrossVersionMOJOLoadTestSuite` (10), `CrossVersionMOJOPipelineLoadTestSuite` (2) and `CrossVersionPipelineLoadTestSuite` (4) compare exactly; they pass on macOS arm64 and fail on Linux x86-64 with "N expected rows are missing and N produced rows are extra". `testMojoPredictions` in `py-scoring` is the reverse. This matters for R.4 if the release build runs on Linux.
- `py-scoring` `distPython` depends on `:sparkling-water-assembly:shadowJar` but packages the jar from `:sparkling-water-assembly-scoring`. Run on its own it zips the package without the jar and the tests fail at import. Building `:sparkling-water-assembly-scoring:shadowJar` first works around it.
- A fresh Python 3.11 image without setuptools fails at import with `No module named 'pkg_resources'`, which is what #5792 (R.3) fixes.