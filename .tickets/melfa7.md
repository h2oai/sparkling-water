---
id: melfa7
status: open
type: task
effort: normal
created: 2026-11-10T23:07:37Z
---
# 4.1 `gradle-spark4.3.properties` + scoring lane build

Step 4.1 of design/RENOVATION_PLAN.md (Phase 4 – JDK 21 and Spark 4.3 → M3 (DBR 18 LTS / 19, JDK 21)).

`macros`, `utils`, `api-generation`, `scoring`, `assembly-scoring`, `py-scoring` on `-Pspark=4.3`; cross-minor shims only (`headerSparkPage` gains a parameter). Verify: `:sparkling-water-scoring:test :sparkling-water-py-scoring:testPython -Pspark=4.3`.

Done = the Verify condition holds; then tk note + tk close.