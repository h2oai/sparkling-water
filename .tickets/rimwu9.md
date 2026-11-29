---
id: rimwu9
status: closed
type: task
effort: easy
created: 2026-11-10T23:07:35Z
---
# 0.7 ADR-001 H2O-3 line and JDK 21

Step 0.7 of design/RENOVATION_PLAN.md (Phase 0 – Baseline, harness and decisions).

`∥` Options: 3.46.0.6 OSS + `sys.ai.h2o.debug.allowJavaVersions=21` set by Sparkling Water in the executor before `H2OStarter.start`; H2O-3 Secure with Java 21; external backend only on DBR 18/19. Needed before M3, not before M1/M2 (both are JDK 17). Ticket 4.5 is rewritten from the chosen option when this closes. Verify: `design/adr/ADR-001-*.md` merged and linked from this plan.

Done = ADR merged under design/adr and linked from the plan; then tk note + tk close.

## Note 2026-11-29T18:56:26Z

ADR-001: 3.46.0.6 OSS for M1-M3, SW passes -allow_unsupported_java on Java 21 (spike passed locally, design/jdk21-spike-2026-11.md); H2O-3 Secure later as 5.12 (larta7); 4.5 (milge8) rewritten.