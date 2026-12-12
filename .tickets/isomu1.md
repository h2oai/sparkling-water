---
id: isomu1
status: open
type: chore
effort: normal
created: 2026-12-12T00:04:13Z
---
# R.6 H2O-3 Secure 3.48.0.1

Step R.6 of design/RENOVATION_PLAN.md (Release track). Per ADR-006 (R.5).

Swap the H2O-3 dependency to Secure 3.48.0.1 behind `h2oMajorVersion`/`h2oBuild` (plus the repository and credentials
ADR-006 sets); Python wheel and R package sources; `generateApi` diff reviewed for 3.46 → 3.48 parameter changes.

Verify: as R.2 on the Secure build, plus the 0.3 Databricks training suite on DBR 16.4 LTS.

Done = the Verify condition holds; then tk note + tk close.