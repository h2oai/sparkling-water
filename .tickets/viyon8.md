---
id: viyon8
status: closed
type: task
effort: normal
created: 2026-11-10T23:07:35Z
---
# 1.7 Replace the RowEncoder shim

Step 1.7 of design/RENOVATION_PLAN.md (Phase 1 – Shrink the surface (Spark 3.5 / Scala 2.12; `./gradlew build` green after every step)).

`ExpressionEncoder(schema)`/`Encoders.row`; delete per-version `RowEncoder.scala`. After this `utils` has no version-specific `scala_spark_<X.Y>` dirs; `scala_spark_others` remains with the shared shims. Verify: core + ml tests + build gate.

Done = the Verify condition holds; then tk note + tk close.

## Note 2026-12-11T01:30:28Z

RowEncoder shim deleted; 3 call sites (utils SchemaUtils, scoring H2OMOJOPipelineModel, core TestUtils) use public Encoders.row(schema), present in Spark 3.5.9 and 4.0.1 (checked jars). utils scala_spark_others now holds only the UDF shim. Verify JDK 11, SPARK_HOME=3.5.9: build -x check ok except R distR; utils 12/12, core 213/215 (2 REPL, removed in 1.13), scoring 69/69, ml 330/338 + 1 skipped (7 XGBoost, Apple Silicon) — all as baseline; spotless ok.