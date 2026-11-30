---
id: milge8
status: open
type: task
effort: hard
created: 2026-11-10T23:07:37Z
---
# 4.5 JDK 21 for training per ADR-001

Step 4.5 of design/RENOVATION_PLAN.md (Phase 4 – JDK 21 and Spark 4.3 → M3 (DBR 18 LTS / 19, JDK 21)).

Internal backend: both start paths add `-allow_unsupported_java` when the Java major version of the JVM starting H2O is in one explicit list (`21`), and log one warning; no user option, no JVM options. Unit test for the list on both sides; H2O-dependent suites, XGBoost included, on JDK 21 on Linux; `H2OMOJOPipelineModel` suites on JDK 21 (licence). Verify: `./gradlew test -Pspark=<v> -PjavaToolchainVersion=21` for 4.1 and 4.3, with the test JVM reporting Java 21.

Done = the Verify condition holds; then tk note + tk close.

## Note 2026-11-10T23:07:48Z

Rewrite this ticket from the ADR-001 decision (ticket 0.7) before starting; the OSS allowJavaVersions path is only one of three options.