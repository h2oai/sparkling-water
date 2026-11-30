---
id: fiwet7
status: open
type: task
effort: hard
created: 2026-11-10T23:07:37Z
---
# 4.7 M3b: training on Azure Databricks

Step 4.7 of design/RENOVATION_PLAN.md (Phase 4 – JDK 21 and Spark 4.3 → M3 (DBR 18 LTS / 19, JDK 21)).

DBR 18 LTS (default JDK 21) and 19 dedicated clusters, `ci/databricksTests`, renovated artifact with `JAVA_OPTIONS=''`; record each executor's Java version, JVM options and H2O self-check (ADR-001). **Milestone M3.**

Done = the Verify condition holds; then tk note + tk close.