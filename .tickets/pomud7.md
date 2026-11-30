---
id: pomud7
status: open
type: task
effort: easy
created: 2026-11-10T23:07:36Z
---
# 3.1 `gradle-spark4.0.properties`

Step 3.1 of design/RENOVATION_PLAN.md (Phase 3 – Spark 4.0 port, then Spark 4.1 → M2 (DBR 18 LTS, JDK 17)).

(Spark 4.0.0, Scala 2.13.16, bytecode target 17, Python 3.12, no `databricksVersion`); porting only, never in `supportedSparkVersions`. Verify: `./gradlew help -Pspark=4.0`.

Done = the Verify condition holds; then tk note + tk close.