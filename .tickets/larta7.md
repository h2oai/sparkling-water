---
id: larta7
status: open
type: task
effort: normal
created: 2026-11-29T18:56:21Z
---
# 5.12 Move to H2O-3 Secure

Step 5.12 of design/RENOVATION_PLAN.md (ADR-001 decision 4). After M3: swap the open-source H2O-3 3.46.0.6 dependency for H2O-3 Secure behind `h2oMajorVersion`/`h2oBuild`; drop the `-allow_unsupported_java` argument (ADR-001 decision 2) if Secure certifies Java 21; settle coordinates, licensing of the published artifacts and release process, with an ADR if the distribution model changes. Verify: the 4.5 suites and the Databricks training suite pass on the Secure build.

Done = the Verify condition holds; then tk note + tk close.