---
id: yanaj5
status: open
type: task
effort: normal
created: 2026-11-10T23:07:37Z
---
# 4.3 Full-tree build on 4.3; advertise

Step 4.3 of design/RENOVATION_PLAN.md (Phase 4 – JDK 21 and Spark 4.3 → M3 (DBR 18 LTS / 19, JDK 21)).

`./gradlew build test -Pspark=4.3`; add 4.3 to `supportedSparkVersions`.

Done = the Verify condition holds; then tk note + tk close.