---
id: evati1
status: closed
type: task
effort: normal
created: 2026-11-10T23:07:35Z
---
# 1.3 ML persistence fixtures + audit

Step 1.3 of design/RENOVATION_PLAN.md (Phase 1 – Shrink the surface (Spark 3.5 / Scala 2.12; `./gradlew build` green after every step)).

Pipelines with H2O estimators/models and every collection-typed `Param` saved by the current release under `ml/src/test/resources/sw_ml_scala_2.12_3.46/`; `CrossVersionPipelineLoadTestSuite`; table of Java-serialised Scala-collection params in `design/persistence-audit.md`. Verify: `./gradlew :sparkling-water-ml:test`.

Done = the Verify condition holds; then tk note + tk close.

## Note 2026-12-07T22:20:01Z

Done. ml/src/test/resources/sw_ml_scala_2.12_3.46: 11 estimator pipelines (every collection-typed param set) + 3 trained pipeline models (TE + GBM with 3 real CV models, GLM, KMeans); CrossVersionPipelineLoadTestSuite (28 tests, no H2O). Generator pins neutral H2O reproducibility info (cloud name, -ip 127.0.0.1, UTC, relative log dir). Audit: design/persistence-audit.md; needs-JSON = interactionPairs (scala.Tuple2) + hyperParameters -> walep8. Side bugs filed: fudar1 (matrix numCols), kumaz1 (Word2Vec preTrained). ml:test 323/330 + 1 skipped; the 7 failures are the baseline XGBoost-on-arm64 set. Mutation (interactionPairs decode -> null) fails estimators/glm + stacked_ensemble.