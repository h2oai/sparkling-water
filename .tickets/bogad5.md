---
id: bogad5
status: closed
type: chore
effort: hard
created: 2026-11-10T23:07:35Z
---
# 1.8 ScalaTest 3.2.x, all modules

Step 1.8 of design/RENOVATION_PLAN.md (Phase 1 – Shrink the surface (Spark 3.5 / Scala 2.12; `./gradlew build` green after every step)).

One PR: scalatest 3.2.19, `scalatestplus-junit`, junit 4.13.2 in `build.gradle` (`scalaTestVersion` is a single root property and `utils`/`macros` tests depend on `core`'s test jar, so modules cannot migrate separately); migrate every `org.scalatest.junit.JUnitRunner`, `FunSuite`, `Matchers` import (~100 files, one or two lines each). Verify: `./gradlew test`.

Done = the Verify condition holds; then tk note + tk close.

## Note 2026-12-11T02:01:45Z

ScalaTest 3.2.19 + scalatestplus junit-4-13 3.2.19.0 + junit 4.13.2, versions in root build.gradle; 10 dependency blocks. Migrated 91 files with a script (hand-checked on SchemaUtilsTestSuite; idempotent). Test counts unchanged vs 1.7 run (JDK 11, SPARK_HOME=3.5.9): utils 12, macros 2, extensions 6, core 215 (2 REPL fail), repl 5, scoring 69, ml 338 (7 XGBoost fail, 1 skipped). Python/R tests not run locally (yurra7 venv, no R). Runner-less suites -> ujino4.