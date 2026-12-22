---
id: mered6
status: open
type: bug
effort: easy
children:
  - bilog3
created: 2026-12-17T02:44:35Z
---
# testMojoPredictions compares probabilities exactly; fails by 1 ULP on Apple Silicon

`py-scoring/tests/unit/with_runtime_spark/test_mojo_predictions.py::testMojoPredictions` (run by both `:sparkling-water-py:testPython` and `:sparkling-water-py-scoring:testPython`) compares MOJO output with `ml/src/test/resources/binom_model_prostate_prediction.csv` using exact `subtract`. On macOS arm64 (JDK 11) one row differs in the last bit:

    ID=44 expected prob0=0.588540918225848  prob1=0.411459081774152
          produced prob0=0.5885409182258479 prob1=0.4114590817741521

Platform floating point (JIT intrinsics for exp/log differ by CPU), not a regression; the expected CSV was presumably produced on x86_64. Compare the probability columns with a tolerance (e.g. 1e-12 relative) in the test, keep the exact check for the other columns. Check whether the Scala counterpart has the same exact comparison.

Verify: the test passes on macOS arm64 and still fails when a probability differs by more than the tolerance.