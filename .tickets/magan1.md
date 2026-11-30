---
id: magan1
status: open
type: task
effort: normal
created: 2026-11-10T23:07:36Z
---
# 3.2 `macros`, `utils` on 4.0

Step 3.2 of design/RENOVATION_PLAN.md (Phase 3 – Spark 4.0 port, then Spark 4.1 → M2 (DBR 18 LTS, JDK 17)).

`hiveClassesArePresent`; 4.x copy of `expose.SparkUserDefinedFunction` (constructor takes `Option[Encoder[_]]`) next to the 3.5 one; cut `utils`'s test dependency on `:sparkling-water-core`/`testArchives` by moving the one `TestUtils` helper into `utils/src/test` (`getLocalDir` needs no change: `SparkConf` extends `ReadOnlySparkConf`). Verify: `-Pspark=4.0 :sparkling-water-utils:test`.

Done = the Verify condition holds; then tk note + tk close.