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