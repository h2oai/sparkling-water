---
id: welpu2
status: open
type: chore
effort: normal
created: 2026-12-12T00:04:13Z
---
# R.2 H2O-3 3.46.0.12

Step R.2 of design/RENOVATION_PLAN.md (Release track).

`h2oBuild` 6 → 12 in `gradle.properties` (3.46.0.12 is the last open-source H2O-3 release before H2O-3 Secure; all 20
`ai.h2o` artifacts the build uses exist on Maven Central). Also check: the H2O Python wheel
(`py/build.gradle` `h2oPythonWheelPackageLocation`, S3 `h2o-release`) and the R package for 3.46.0.12 exist; the
external backend's H2O driver / extended jar for 3.46.0.12; `ParameterResolver`/generated params still match H2O's
schemas (`generateApi` diff reviewed); doc pages that name 3.46.0.6.

Verify: `./gradlew build -x check`; `core`, `ml`, `scoring`, `utils`, `extensions` tests = baseline
(design/baseline-2026-11.md); the 1.2/1.3 persistence fixtures still load (`CrossVersion*` suites).

Done = the Verify condition holds; then tk note + tk close.

## Note 2026-12-12T00:14:47Z

Found during R.1 (2026-12-11): h2o.ai blog 'Changes coming to H2O-3 open source' (2026-08-12, https://h2o.ai/blog/2026/changes-coming-to-h2o-3-open-source/) says that from 3.46.0.12 the MOJO runtime, Hadoop, Kubernetes deployment and Sparkling Water are scheduled to leave the open-source distribution channels, and that Sparkling Water is locked to 3.46.0.6. Checked on Maven Central: all 20 ai.h2o artifacts SW uses exist at 3.46.0.12 with near-identical jar sizes (h2o-ext-mojo-pipeline, h2o-genmodel, persist-hdfs, hive included); the H2O Python wheel rel-3.46.0/12 exists on S3. Still to check in R.2: Hadoop h2odriver / extended jar for the external backend, the R package, and with the user whether releasing SW on 3.46.0.12 fits the announced channel removal.

## Note 2026-12-12T01:04:25Z

Decision (user, 2026-12-11): ignore the blog announcement; build and release on the 3.46.0.12 artifacts published on Maven Central.