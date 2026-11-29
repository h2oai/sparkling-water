---
id: milge8
status: open
type: task
effort: hard
created: 2026-11-10T23:07:37Z
---
# 4.5 JDK 21 for training per ADR-001

Step 4.5 of design/RENOVATION_PLAN.md (Phase 4 – Spark 4.1 / 4.2 → M3 (DBR 18 LTS / 19, JDK 21)).

Per ADR-001: Sparkling Water adds `-allow_unsupported_java` to the arguments of every H2O node it starts (internal workers, local-mode node, external launcher) when the Java major version is in one explicit list (`21`), and logs one warning; no user option, no JVM options. Unit test for the argument builder on both sides of the list; H2O-dependent suites, XGBoost included, on JDK 21 on Linux. Verify: `./gradlew test -Pspark=4.2` on JDK 21.

Done = the Verify condition holds; then tk note + tk close.

## Note 2026-11-10T23:07:48Z

Rewrite this ticket from the ADR-001 decision (ticket 0.7) before starting; the OSS allowJavaVersions path is only one of three options.