---
id: hezat4
status: closed
type: task
effort: normal
created: 2026-11-10T23:07:35Z
---
# 1.1 Scoring test source set

Step 1.1 of design/RENOVATION_PLAN.md (Phase 1 – Shrink the surface (Spark 3.5 / Scala 2.12; `./gradlew build` green after every step)).

Create `scoring/src/test` with its own Spark-only `SparkTestContext` (local `SparkSession`, no H2O); add `testImplementation` spark-core/sql/mllib, scalatest, junit to `scoring/build.gradle` with **no** dependency on `:sparkling-water-core` or its `testArchives`, so the suite compiles on 2.13 / 4.0 / JDK 21 ahead of `core`. Move the H2O-free MOJO suites (`H2OMOJOModelSparkRuntimeIndependencyTestSuite`, `H2OMOJOModelParallelTestSuite`, `H2OMOJOPipelineModelTestSuite`) from `ml` to `scoring`. Verify: `./gradlew :sparkling-water-scoring:test` runs the moved suites.

Done = the Verify condition holds; then tk note + tk close.

## Note 2026-11-11T03:13:04Z

Baseline 0.1 finding: H2OMOJOPipelineModelTestSuite needs a Driverless AI license (17 tests fail with 'License could not be found!' without one). Moving it into scoring makes the scoring gate depend on a license. Move only the two H2O-3 MOJO suites, or keep the pipeline suite behind a license-present assumption (assume/cancel when DRIVERLESS_AI_LICENSE_FILE/KEY is unset).

## Note 2026-11-30T03:21:31Z

Done: 3 suites moved to scoring with SparkOnlyTestContext (no core/testArchives); fixtures stay in ml/src/test/resources (shared with py/py-scoring/R by path), included per file in scoring/build.gradle. Pipeline suite gated by -PtestMojoPipeline=true (fixes ml's exclude, which named a non-existent class). RuntimeIndependency suite lacked @RunWith and never ran; now runs. JDK 11: 3/3 without licence, 22/22 with -PtestMojoPipeline=true + DAI licence. Root spotless misc now excludes build/** (it scanned test-result XML).