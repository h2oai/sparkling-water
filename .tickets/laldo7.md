---
id: laldo7
status: open
type: task
effort: hard
created: 2026-11-10T23:07:37Z
---
# 5.1 Azure Databricks CI job

Step 5.1 of design/RENOVATION_PLAN.md (Phase 5 – Breadth, CI, docs, release).

`ci/Jenkinsfile-databricks` rewritten for Azure and the current CLI; reads `databricksVersion` per property file; matrix over 16.4 LTS (2.13), 18 LTS (JDK 17 and 21), 19; scoring runner + full tests; dedicated access mode in the cluster JSON.

Done = the Verify condition holds; then tk note + tk close.

## Note 2026-11-21T02:21:10Z

Compare each CI run's phase timings with design/baseline-timings/ (from 0.3a) and flag regressions beyond a tolerance.

## Note 2026-11-28T22:14:59Z

ADR-005: CI decides runtime support (ADR-002 minor + green CI), scoring and training tracked separately per DBR; add H2OMOJOPipelineModel and scoring on autoscaling to make them supported; after 2.1b run training with JAVA_OPTIONS=''.