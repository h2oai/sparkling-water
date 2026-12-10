---
id: tolas2
status: open
type: chore
effort: easy
created: 2026-12-10T04:04:11Z
---
# 5.9b One source for the Spark version support table

The Spark minor -> deprecated/unsupported table lives twice: core `ai.h2o.sparkling.SparkVersionSupport.statuses`
(Scala, H2OContext start-up log and warning) and py-scoring `ai/h2o/sparkling/SparkVersionSupport.py` `STATUSES`
(PySparkling initializer warning). Both are empty today.

Move the table to one place, e.g. `gradle.properties`, and generate it into `BuildInfo` and the Python package,
so deprecating a Spark minor (3.x once 4.x ships) is one edit.

Done = one table drives both the Scala and the Python warnings; tests on both sides read it.