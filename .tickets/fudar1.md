---
id: fudar1
status: open
type: bug
effort: easy
created: 2026-12-07T22:04:13Z
---
# 1.11a Fix NullableMatrixArrayParam numCols encoding

`NullableMatrixArrayParam.jsonEncode` (ml/src/main/scala/ai/h2o/sparkling/ml/params/NullableMatrixArrayParam.scala) writes
`matrix.numRows` as `numCols`, so a non-square matrix (the normal case for DeepLearning/AutoEncoder `initialWeights`)
is saved with wrong dimensions and fails to load (`DenseMatrix` requires values.length == numRows * numCols).
Found by the 1.3 audit (design/persistence-audit.md); the 1.3 fixture uses square matrices only.

Fix the encoder; keep reading the old form (a square matrix written by the old encoder is correct; a non-square one
cannot be recovered beyond values length / numRows). Add a test that a non-square matrix round-trips and extend the
`deep_learning` estimator fixture only when a new fixture set is generated. Verify: `:sparkling-water-ml:test`.