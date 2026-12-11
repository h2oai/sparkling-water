---
id: pelaw5
status: open
type: chore
effort: normal
blocked-by: [oluye9, yutud2, gunwe5]
created: 2026-11-10T23:07:36Z
---
# 2.1 Gradle 8.x

Step 2.1 of design/RENOVATION_PLAN.md (Phase 2 – Toolchain and M1 (Scala 2.13 on Spark 3.5 → DBR 16.4 LTS)).

Wrapper 8.10+, shadow 8.x, `gradle-use-python` 4.x, spotless 6.x, docker plugin 9.x, release 3.x. Starts after 1.13–1.15 (REPL and Flow modules removed, `tk dep`), so no build file is migrated only to be deleted. Verify: `./gradlew build -x check`, `distPython`, `spotlessCheck`.

Done = the Verify condition holds; then tk note + tk close.