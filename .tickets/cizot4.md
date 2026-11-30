---
id: cizot4
status: open
type: task
effort: hard
created: 2026-11-10T23:07:37Z
---
# 3.16 M2b: training on Azure Databricks

Step 3.16 of design/RENOVATION_PLAN.md (Phase 3 – Spark 4.0 port, then Spark 4.1 → M2 (DBR 18 LTS, JDK 17)).

DBR 18 LTS dedicated cluster on its JDK 17 fallback, `ci/databricksTests`, 1.3 fixtures; Spark UI tab renders. Flip the `spark=4.1` default (ADR-002). **Milestone M2.**

Done = the Verify condition holds; then tk note + tk close.