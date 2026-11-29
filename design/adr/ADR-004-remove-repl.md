# ADR-004: Remove the embedded Scala REPL

- Status: accepted
- Date: 2026-11-28
- Context documents: `design/RENOVATION_GOAL_SPARK_4.x.md` (section 3.4), `design/RENOVATION_PLAN.md` (steps 0.6,
  1.13), [ADR-003](ADR-003-remove-flow-proxy.md)

## Context

The `repl` module (`ai.h2o.sparkling.repl`) wraps the Scala 2.11-era `IMain` so that Flow "Scala cells" can run code in
the driver. Its uses:

- `ScalaInterpreterServlet` on the driver proxy (`/3/scalaint`), enabled by `spark.ext.h2o.repl.enabled` (default on);
- `H2OConf.checkSparkConf`, which sets `spark.repl.class.outputDir` to the interpreter's class directory;
- a dummy `GET /3/scalaint` handler on the H2O nodes (`extensions`), which Flow uses to decide whether to show the
  Sparkling Water cells.

Nothing in `ml`, `scoring`, `extensions` (apart from that dummy handler), `examples`, Python or R uses it. Scala 2.13
restructured the interpreter API (`IMain` constructor, `JPrintWriter`, `shell` package), so the module would need a
rewrite for Spark 4. ADR-003 removes the proxy that serves it.

## Decision

1. **Delete the `repl` module** and every reference: `settings.gradle`, the root project lists, `core`, `utils`
   (test), `assembly` and `dist`.
2. **Delete the Scala cell backend**: `backend/api/scalainterpreter/*` and its tests, the dummy `/3/scalaint` handler
   and `SparklingWaterAvailableHandler` on the H2O nodes, and the `spark.repl.class.outputDir` setting in
   `H2OConf.checkSparkConf`.
3. **Remove the options**: `spark.ext.h2o.repl.enabled`, `spark.ext.scala.int.default.num`,
   `spark.ext.h2o.flow.scala.cell.async`, `spark.ext.h2o.flow.scala.cell.max.parallel`.
4. No replacement. Notebooks (Databricks, Jupyter) and `spark-shell` with the Sparkling Water jar are the interactive
   environments.

## Consequences

- Spark's own `spark-repl` artifact is unaffected: tests and `api-generation` keep using it.
- Flow, where users still open it at an H2O node, no longer offers Sparkling Water cells.
- Setting a removed option has no effect; the migration guide (step 5.9) lists them.
- Delivery: step 1.13.
