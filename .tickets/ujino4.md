---
id: ujino4
status: open
type: bug
effort: easy
created: 2026-12-11T02:01:29Z
---
# 1.8a Run JSONDataFrameSerializerTestSuite (missing JUnit runner)

`utils/src/test/scala/ai/h2o/sparkling/ml/utils/JSONDataFrameSerializerTestSuite.scala` extends
`DataFrameConversionSuiteBase` but has no `@RunWith(classOf[JUnitRunner])`, so Gradle never runs it (true before and
after the ScalaTest 3.2 migration in 1.8: `utils` reports 1 suite, 12 tests).

Add the annotation, run `:sparkling-water-utils:test`, and fix or file what fails. Check for other suites without
the runner: `git grep -L "RunWith" -- '*TestSuite.scala'`.

Done = the suite runs in `:sparkling-water-utils:test`; any other runner-less suites are listed in a tk note.

## Note 2026-12-11T02:01:45Z

Also without the runner: core/src/test/scala/ai/h2o/sparkling/backend/converters/DataExchangeTestSuite.scala. (core/src/bench/.../BenchSuite.scala is a base trait, fine.)