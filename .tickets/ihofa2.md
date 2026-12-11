---
id: ihofa2
status: closed
type: task
effort: normal
created: 2026-11-10T23:07:35Z
---
# 1.9 Collections compat: `utils`, `extensions`, `scoring` main sources

Step 1.9 of design/RENOVATION_PLAN.md (Phase 1 – Shrink the surface (Spark 3.5 / Scala 2.12; `./gradlew build` green after every step)).

Add `scala-collection-compat`; `JavaConverters` → `scala.jdk.CollectionConverters`; procedure syntax, `WrappedArray`/`Traversable`/`Stream`. Verify: `compileScala` of the three modules with `-Xfatal-warnings` (pre-existing unrelated warnings are fixed or excluded in the same PR), then their tests.

Done = the Verify condition holds; then tk note + tk close.

## Note 2026-12-11T23:43:03Z

Done: scala-collection-compat 2.7.0 (= Spark's, per-Spark property) as utils api dep, bundled only in assembly-extensions; JavaConverters -> scala.jdk.CollectionConverters (16); procedure syntax (1); failOnScalaWarnings() opt-in (-deprecation -unchecked -Xfatal-warnings) on utils/extensions/scoring main; Class.newInstance -> DataFrameSerializer.forClassName (4 call sites); 2.13 probe warnings fixed (explicit .toSeq x10, Ordering.Iterable -> explicit Seq ordering, implicit type, Long->Double explicit). Verify JDK 11: all test/integTest/bench classes compile; utils 35, extensions 6, scoring 69 pass; core 215 (2 REPL), ml 338 (7 XGBoost) = baseline. 2.13 probe: three modules warning-free. Long precision follow-up: lusoj4.