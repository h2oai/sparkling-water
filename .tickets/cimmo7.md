---
id: cimmo7
status: closed
type: chore
effort: easy
created: 2026-11-29T19:39:25Z
---
# Correct the DBR 19 matrix: Spark 4.3 in M3, 4.2 upstream-only

## Note 2026-11-29T19:40:04Z

DBR 19 = Spark 4.3.0, DBR 18 LTS = 4.1.0, no runtime ships 4.2 (Azure release notes, 2026-11-29). M3 = 4.1 + 4.3, M4 = 4.2 upstream-only; goal doc, ADR-002 (amendment), plan Phase 4/5.2 and tickets updated.

## Note 2026-11-30T03:11:57Z

Spark 4.0 reduced to a porting step (user: no need for 4.0): M2 = Spark 4.1 on DBR 18 LTS with JDK 17 fallback, default spark=4.1 at M2, 4.0 property file deleted at 3.14a; new steps 3.5a (donuj8) and 3.14a (comay3); Phase 4 = JDK 21 + 4.3. Codex PR-5780 fixes: property names (bytecodeTargetVersion/javaToolchainVersion), -PjavaToolchainVersion=21 in JDK 21 verifies, 4.1 on Scala 2.13.16, Python DoD aligned.