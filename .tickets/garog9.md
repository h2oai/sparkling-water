---
id: garog9
status: open
type: bug
effort: normal
created: 2026-12-11T02:52:03Z
---
# 2.7a Re-enable DataExchangeTestSuite (Spark <-> H2OFrame round trips)

`core/src/test/scala/ai/h2o/sparkling/backend/converters/DataExchangeTestSuite.scala` has not run since 2020:
commit d0ba7db43 (SW-2216, REST-based conversion) removed only its `@RunWith(classOf[JUnitRunner])`.

With the runner added back (JDK 11, Spark 3.5.9, ScalaTest 3.2.19): 462 tests, 82 fail.
- 71: Boolean columns come back from H2O as TINYINT, so the `EXCEPT` comparison in
  `TestUtils.assertDataFramesAreIdentical` throws `INCOMPATIBLE_COLUMN_TYPE` (H2O has no boolean type).
- 11: distinct row counts differ (e.g. 16 expected, 17 produced), all with `...AndSomeNulls` byte/short columns.

Decide the contract per type (Boolean -> byte as documented behaviour, or restore Boolean from metadata; how nulls in
small integer columns survive), encode it in the test expectations or fix the converter, then add the runner back.
Training path (`asH2OFrame` / `asSparkFrame`), so needed before M1b training on Databricks.

Done = the suite runs in `:sparkling-water-core:test` and passes; the per-type contract is written down.