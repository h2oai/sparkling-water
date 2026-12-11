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
- 49 `INCOMPATIBLE_COLUMN_TYPE` from the `EXCEPT` in `TestUtils.assertDataFramesAreIdentical`: the round trip
  returns Boolean columns as BOOLEAN, but `DataExchangeTestSuite.getExpectedDataFrame` still casts expected Booleans
  to `ByteType` (the pre-2020 behaviour). Mostly `Booleans` / `BooleansAndSomeNulls`, also some byte, float, long and
  sparse-vector pairs.
- 29 distinct row counts differ (e.g. 16 expected, 17 produced), mostly with `BooleansAndSomeNulls`, also nullable
  bytes, bytes, shorts and integers.
- 4 EOF failures (`BooleansAndSomeNulls`, `StringsAndSomeNulls`, `Doubles`, `BytesAndSomeNulls`, `Strings`).
Counts are by first failure message per test, from
`core/build/test-results/test/TEST-ai.h2o.sparkling.backend.converters.DataExchangeTestSuite.xml`.

Decide the contract per type (Booleans already survive as BOOLEAN, so the byte cast in the expectation looks stale;
how nulls survive in Boolean and small integer columns; what the EOF failures are), encode it in the test
expectations or fix the converter, then add the runner back.
Training path (`asH2OFrame` / `asSparkFrame`), so needed before M1b training on Databricks.

Done = the suite runs in `:sparkling-water-core:test` and passes; the per-type contract is written down.