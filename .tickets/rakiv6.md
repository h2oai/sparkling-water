---
id: rakiv6
status: closed
type: chore
effort: easy
created: 2026-12-11T20:21:42Z
---
# Phase 2 order: 2.1a first, 2.1b after the scoring lane, 2.3 waits on 1.9 and 1.10

Phase 2's scoring-lane toolchain steps can run in parallel with the rest of Phase 1, so the order inside Phase 2
should let them start now (`tk ready muhem3`).

- 2.1a moves ahead of 2.1: it is small, touches only `gradle/sparkTest.gradle` and `gradle/scala.gradle`, and lets
  every later step be tested on JDK 17. 2.1 (Gradle 8.x) rewrites build files across the tree and is easier to land
  once 2.1a is in.
- 2.1b moves behind 2.5 (M1a): it fixes the internal backend (`H2OContext.getOrCreate` in `core`), which the scoring
  lane never starts. It stays ahead of 2.6, the first training-lane step.
- 2.3 gets `tk dep` on 1.9 and 1.10, the two Phase 1 steps it needs. 2.1a and 2.2 need nothing from Phase 1.
- Review: 2.1a verifies `utils` + `scoring` on JDK 17; the `core` check moves to 2.1b, because `core`'s suites start an
  `H2OContext` and Spark's `JavaModuleOptions` list has no flag for the `sun.net.www` handlers 2.1b removes.
- Review: 2.1 (Gradle 8.x) moves behind 2.2 and gets `tk dep` on 1.13–1.15, so no build file of the REPL or Flow
  modules is migrated only to be deleted. 2.2 needs no Gradle 8 (toolchains work on the current 7.6).

No step is added, dropped or renumbered. `design/RENOVATION_PLAN.md` lists Phase 2 in the same order.

Done = the tree and the plan agree; `tk fsck` passes.
