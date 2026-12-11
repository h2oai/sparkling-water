---
id: fopim6
status: open
type: task
effort: normal
blocked-by: [ihofa2, jolva8]
created: 2026-11-10T23:07:36Z
---
# 2.3 Spark 3.5 / Scala 2.13: `macros`, `utils`, `api-generation`, `scoring`

Step 2.3 of design/RENOVATION_PLAN.md (Phase 2 – Toolchain and M1 (Scala 2.13 on Spark 3.5 → DBR 16.4 LTS)).

`scalaTestVersions['2.13']`, 2.13 `scalaVersion` set to the patch DBR 16.4 LTS ships (recorded in `gradle-spark3.5.properties`); `-Ymacro-annotations` replaces macro-paradise in `gradle/scala.gradle` for 2.13 (`scoring`'s `generateApi` builds `api-generation`, so it must be on 2.13 here). Verify: `./gradlew :sparkling-water-scoring:test -Pspark=3.5 -PscalaVersion=2.13.<dbr>`.

Done = the Verify condition holds; then tk note + tk close.

## Note 2026-12-11T23:21:43Z

1.9 probe (2026-12-11, -PscalaVersion=2.13.12, init script replacing -target with '-release 8' and adding -Ymacro-annotations): utils, extensions, scoring main (incl. scoring src-gen and api-generation main) compile on 2.13 with no warnings in the three modules. Left for 2.2/2.3: -target is deprecated on 2.13 and fatal under failOnScalaWarnings (2.2 -release); api-generation main has 3 warnings (Array->IndexedSeq copy in OutputResolver:36 and ParameterResolver:67, non-exhaustive match in ModelMetricsTemplate:80), 1.18 scope. Test sources not probed.