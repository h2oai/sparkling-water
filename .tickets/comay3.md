---
id: comay3
status: open
type: task
effort: normal
created: 2026-11-30T03:11:36Z
---
# 3.14a Full tree on 4.1; advertise 4.1; delete the 4.0 property file

Step 3.14a of design/RENOVATION_PLAN.md (Phase 3 – Spark 4.0 port, then Spark 4.1 → M2 (DBR 18 LTS, JDK 17)).

`supportedSparkVersions=3.5 4.1`, assembly exclusions re-derived from the 4.1 tree; `gradle-spark4.0.properties` goes (ADR-002: 4.0 is a porting step only). Verify: `./gradlew build test -Pspark=4.1` + checker; `./gradlew build -Pspark=3.5` still green.

Done = the Verify condition holds; then tk note + tk close.