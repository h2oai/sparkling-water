---
id: bilog3
status: closed
type: bug
effort: easy
created: 2026-12-22T17:19:59Z
---
# Scala stored-prediction tests compare floating-point values exactly; 16 fail on Linux x86-64

Scala counterpart of `mered6`. PR #5811 (by Rohan Silva).

The stored predictions in `sw_scoring_scala_2.12_3.46` and `sw_ml_scala_2.12_3.46` were generated on macOS arm64 and compared exactly. On Linux x86-64 the JIT computes `exp` with CPU-specific intrinsics, so some probabilities differ in the last bit and 16 tests fail: `CrossVersionMOJOLoadTestSuite` (10), `CrossVersionPipelineLoadTestSuite` (4), `CrossVersionMOJOPipelineLoadTestSuite` (2).

Compare the floating-point values of the stored predictions with a tolerance of 1e-12, relative to the larger value and to 1. Schema, row counts and every other value stay exact, and so does `assertSameRows` for its other callers. Test code only.

Verify: the three suites pass on Linux x86-64 and macOS arm64, and still fail when a value differs by more than the tolerance.

## Note 2026-12-22T17:20:15Z

PR #5811 at effb2a6d5: full CI (Linux x86-64, both backends) passes, run 51070865275. Merge it before #5805, whose new checks fail on these 16 tests. The Python test, `testMojoPredictions`, is not covered and stays in `mered6`.

## Note 2026-12-22T17:23:01Z

Merged as d5a63bbe0 (#5811). Next: update #5805 with this fix and re-run its CI; the Python test stays in `mered6`.