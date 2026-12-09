---
id: hevat2
status: closed
type: task
effort: easy
created: 2026-12-08T00:03:02Z
---
# 1.3b DAI pipeline fixtures with contributions and prediction intervals

Extend the 1.2 fixtures (`ScoringFixtures.MOJOPipelines`, `sw_scoring_scala_2.12_3.46/`) beyond the single
default-settings `dai_pipeline`: saved by the current 2.12 / Spark 3.5 release with `withContributions`
(`daiMojoShapley`), `withInternalContributions` (`daiMojoShapleyInternal`), `withPredictionInterval`
(`daiPredictionInterval`), and a multi-output pipeline (`mojo2_multiple_outputs`), each with input, expected output and
`schema.json`. These exercise the persisted `outputSubCols*`/`outputSubTypes*` params. Captured **before** any
serialization-affecting change (1.4 onwards). Regenerate with `ScoringFixtureGenerator`; scan for machine data.

Verify: `./gradlew :sparkling-water-scoring:test` (licence set) runs `CrossVersionMOJOPipelineLoadTestSuite` over all
pipeline fixtures; a mutation (swap two fixtures' MOJOs) fails them.

## Note 2026-12-09T20:04:52Z

Added dai_pipeline_{contributions,internal_contributions,prediction_interval,multiple_outputs}, each scoring its own example.csv. Pipelines now use the fixture name as uid: the backend cache is keyed by uid and all MOJOs are named pipeline.mojo, so the new fixtures scored with dai_pipeline's MOJO (filed sikis4 / 1.11d); dai_pipeline regenerated for its new uid, other fixtures restored from git. scoring/build.gradle now declares the fixture dir as a test input: the resource includes filtered it out, so a changed fixture left test UP-TO-DATE (the first mutation run passed without running). Verified: pipeline suite 10/10; swapping the MOJOs of contributions and multiple_outputs fails their 4 tests; scoring:check green (69 tests); machine-data scan clean. internal_contributions adds 7.2 MB (copy of the existing daiMojoShapleyInternal MOJO).