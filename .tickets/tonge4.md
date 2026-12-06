---
id: tonge4
status: closed
type: bug
effort: easy
created: 2026-12-06T04:33:35Z
---
# Scoring needs api-generation at runtime: move MetricNameConverter to utils

`H2OMOJOModel.extractCrossValidationMetricsSummary` (scoring) calls `ai.h2o.sparkling.api.generation.common.MetricNameConverter`,
but `scoring` has `api-generation` only as `compileOnly`, and `assembly-scoring` does not ship it. Evaluating the
cross-validation metrics summary of a MOJO that has one (e.g. `gbm_cv.mojo`) — including saving the model — fails with
`ClassNotFoundException: ...MetricNameConverter$` on the scoring-only classpath. Found while generating step 1.2 fixtures.

Fix: move `MetricNameConverter` to `utils` (`ai.h2o.sparkling.utils`), which both `scoring` and `api-generation` depend on.
Verify: a scoring test reads the CV metrics summary of `gbm_cv.mojo` on the scoring test classpath (no api-generation).

## Note 2026-12-06T04:35:21Z

Moved to utils as ai.h2o.sparkling.utils.MetricNameConverter; H2OMOJOModelCrossValidationTestSuite (scoring, no api-generation on classpath) failed with ClassNotFoundException before, passes after.