---
id: lusoj4
status: open
type: bug
effort: easy
created: 2026-12-11T23:15:39Z
---
# 2.7b External backend: Long columns lose precision above 2^53

`extensions/.../serde/ChunkAutoBufferReader.scala` `addToChunk(chunk, data: Long)` calls `chunk.addNum(data)`.
`water.fvec.NewChunk` (H2O-3 3.46.0.6) has `addNum(double)` and `addNum(long, int)` but no `addNum(long)`, so every
long goes through `double`: values above 2^53 (9007199254740992) are rounded on the H2O side of the external backend.
1.9 made the widening explicit (`data.toDouble`) without changing behaviour.

Check with a round-trip test (Spark Long column with `Long.MaxValue` and `2^53 + 1` through the external backend, or
a unit test on `ChunkAutoBufferReader`); if it rounds, call `addNum(data, 0)` and compare with how the internal
backend writes longs. Related contract work: 2.7a (`garog9`).