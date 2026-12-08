---
id: hevat2
status: open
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