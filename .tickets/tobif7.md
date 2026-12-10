---
id: tobif7
status: closed
type: task
effort: normal
created: 2026-11-10T23:07:35Z
---
# 1.6 Collapse the UDF shim

Step 1.6 of design/RENOVATION_PLAN.md (Phase 1 – Shrink the surface (Spark 3.5 / Scala 2.12; `./gradlew build` green after every step)).

Keep `ai.h2o.sparkling.sql.functions.udf` and `org.apache.spark.sql.expose.SparkUserDefinedFunction` as one copy in `utils/src/main/scala_spark_others`. Do **not** switch the 12 call sites to the public `functions.udf(f, dataType)`: it throws unless `spark.sql.legacy.allowUntypedScalaUDF` is set (Spark ≥ 3.0) and the call sites return dynamic `StructType` rows. Verify: `:sparkling-water-scoring:test :sparkling-water-ml:test`.

Done = the Verify condition holds; then tk note + tk close.

## Note 2026-12-10T08:16:04Z

Collapse already done by 1.5 (one copy of functions.udf and SparkUserDefinedFunction in utils scala_spark_others, 12 call sites). This step rewrote the functions.scala doc comment (why the untyped shim exists). Verify on JDK 11: scoring 69/69; ml 338 run, 7 failed (all XGBoost, Apple Silicon, same as baseline), 1 skipped.