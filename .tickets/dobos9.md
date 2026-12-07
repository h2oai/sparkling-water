---
id: dobos9
status: closed
type: task
effort: normal
created: 2026-11-10T23:07:35Z
---
# 1.2 Scoring persistence fixtures

Step 1.2 of design/RENOVATION_PLAN.md (Phase 1 – Shrink the surface (Spark 3.5 / Scala 2.12; `./gradlew build` green after every step)).

Models and `H2OMOJOModel`/`H2OMOJOPipelineModel` pipelines saved by the current 2.12 release under `scoring/src/test/resources/sw_scoring_scala_2.12_3.46/` (same convention as `ml/src/test/resources/sw_mojo_scala_2.12_df_java_serde`); `CrossVersionMOJOLoadTestSuite` loads, transforms and round-trips them. Captured **before** any serialization-affecting change. Verify: `./gradlew :sparkling-water-scoring:test`.

Done = the Verify condition holds; then tk note + tk close.

## Note 2026-12-06T04:42:31Z

10 fixtures (9 H2O MOJO incl. CV, contributions, PCA, stacked ensemble, Spark PipelineModel; 1 DAI pipeline) generated on JDK 11 / Spark 3.5.0 / Scala 2.12 / H2O-3 3.46.0.6 by ScoringFixtureGenerator. Output schema pinned in schema.json because Parquet relaxes nested nullability. CrossVersionMOJOLoadTestSuite 26/26, CrossVersionMOJOPipelineLoadTestSuite 2/2 (licence-gated). Mutation check: swapping a fixture's model fails both prediction tests. Found and fixed tonge4 (MetricNameConverter in api-generation) on the way. pca fixture metadata contains JVM args with a former developer's home path, copied from pca_prostate.mojo (already public in the repo).

## Note 2026-12-06T20:43:58Z

Codex review of PR 5782 applied: gbm_cross_validation now carries 3 attached CV models (MOJOs carry none; only H2O training does); details compared generically over all Params, for loaded-vs-embedded-MOJO and after a save/load round trip, children included; row comparison uses both-way exceptAll. 36/36 + 2/2. Mutation: writer skipping CV models fails both round-trip tests.