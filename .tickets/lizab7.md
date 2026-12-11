---
id: lizab7
status: open
type: task
effort: easy
created: 2026-11-11T03:18:49Z
---
# 2.1a Spark Java 17 module flags for test JVMs

Step 2.1a of design/RENOVATION_PLAN.md (Phase 2 – Toolchain and M1). Found by baseline 0.1.

Add Spark's `--add-opens` options (the list in Spark's `JavaModuleOptions`) as `jvmArgs` of the `test`, `integTest` and `bench` tasks in `gradle/sparkTest.gradle` and `gradle/scala.gradle`, only when the test JVM is 17 or newer (baseline: every Spark suite aborts on JDK 17 with IllegalAccessError on sun.nio.ch.DirectBuffer). Verify: `:sparkling-water-utils:test :sparkling-water-scoring:test` on JDK 17 match the JDK 11 baseline in design/baseline-2026-11.md. `core` on JDK 17 is verified in 2.1b: its suites start an `H2OContext`, which also needs the `sun.net.www.protocol.http(s)` handlers removed (Spark's `JavaModuleOptions` list has no flag for them).

Done = the Verify condition holds; then tk note + tk close.