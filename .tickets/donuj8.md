---
id: donuj8
status: open
type: task
effort: normal
created: 2026-11-30T03:11:35Z
---
# 3.5a `gradle-spark4.1.properties` + scoring lane on 4.1

Step 3.5a of design/RENOVATION_PLAN.md (Phase 3 – Spark 4.0 port, then Spark 4.1 → M2 (DBR 18 LTS, JDK 17)).

Spark 4.1.0, Scala 2.13.16 (the DBR 18 LTS patch), bytecode target 17, Python 3.10–3.12, `databricksVersion=18.x-scala2.13`; `macros`, `utils`, `api-generation`, `scoring`, `assembly-scoring`, `py-scoring` on `-Pspark=4.1`, cross-minor shims only. Verify: `:sparkling-water-scoring:test :sparkling-water-py-scoring:testPython -Pspark=4.1`.

Done = the Verify condition holds; then tk note + tk close.