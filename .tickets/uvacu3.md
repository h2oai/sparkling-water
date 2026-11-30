---
id: uvacu3
status: open
type: task
effort: normal
created: 2026-11-10T23:07:37Z
---
# 3.14 Full `assembly` + `assembly-extensions` on 4.0

Step 3.14 of design/RENOVATION_PLAN.md (Phase 3 – Spark 4.0 port, then Spark 4.1 → M2 (DBR 18 LTS, JDK 17)).

Exclusions, checker. Verify: `:sparkling-water-assembly:shadowJar -Pspark=4.0` + checker; `./gradlew build -Pspark=3.5` still green.

Done = the Verify condition holds; then tk note + tk close.