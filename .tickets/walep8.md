---
id: walep8
status: open
type: task
effort: normal
created: 2026-11-10T23:07:36Z
---
# 1.11 Fix unsafe params

Step 1.11 of design/RENOVATION_PLAN.md (Phase 1 – Shrink the surface (Spark 3.5 / Scala 2.12; `./gradlew build` green after every step)).

Store "needs JSON" params from the 1.3 audit as JSON/arrays via the Spark ML paramMap; keep reading the old form. Verify: both `CrossVersion*` suites + scoring + ml tests.

Done = the Verify condition holds; then tk note + tk close.

## Note 2026-12-07T22:04:19Z

Input from 1.3: design/persistence-audit.md 'Needs JSON' = interactionPairs (NullableStringPairArrayParam, ml + scoring copies; scala.Tuple2 SUID differs 2.12/2.13) and H2OGridSearch.hyperParameters (HyperParamsParam, AutoBuffer putASer). Old forms are pinned by ml/src/test/resources/sw_ml_scala_2.12_3.46 estimators/glm, stacked_ensemble, grid_search_gbm, grid_search_deep_learning; CrossVersionPipelineLoadTestSuite must stay green.