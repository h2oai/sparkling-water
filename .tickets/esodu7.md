---
id: esodu7
status: closed
type: task
effort: easy
created: 2026-12-08T00:03:02Z
---
# 1.3a DAI pipeline tests run by default

The `H2OMOJOPipelineModel` suites must run in every Verify, not only when someone remembers `-PtestMojoPipeline=true`.
Today `testMojoPipeline=false` in `gradle.properties` excludes `H2OMOJOPipelineModelTestSuite` and
`CrossVersionMOJOPipelineLoadTestSuite` (`scoring`), and the pipeline tests in `py-scoring` and `py`, so every
`:sparkling-water-scoring:test` Verify in Phases 2–4 passes without touching them.

Flip the default to `true`. When it is `true` and neither `DRIVERLESS_AI_LICENSE_FILE` nor `DRIVERLESS_AI_LICENSE_KEY`
is set, the test tasks fail before running, with a message naming the variables and the explicit opt-out
`-PtestMojoPipeline=false`. One place decides this (a shared Gradle helper used by `scoring`, `py-scoring`, `py`).
Update CLAUDE.md "Local builds" and `design/baseline-2026-11.md` notes accordingly. Never print or commit licence contents.

Verify: `./gradlew :sparkling-water-scoring:test` with the licence runs both pipeline suites (test report lists them);
without it, fails fast with the message; with `-PtestMojoPipeline=false` it passes without them.

## Note 2026-12-09T03:49:49Z

Done: testMojoPipeline=true in gradle.properties; mojoPipelineTestsEnabled + requireDriverlessAiLicense in gradle/utils.gradle used by scoring, py, py-scoring. Licence check mirrors the MOJO2 runtime lookup (LicenseConsts): DRIVERLESS_AI_LICENSE_KEY, DRIVERLESS_AI_LICENSE_FILE if it names a file, else ~/.driverlessai/license.sig (verified: runtime passes with a bogus FILE when the default exists). Verified on JDK 11: no licence -> scoring:test fails in 7s with the message; bad FILE + no default -> fails; invalid flag value -> fails at configuration; -PtestMojoPipeline=false -> passes without pipeline suites; with licence -> 61 tests incl. H2OMOJOPipelineModelTestSuite 19/19 and CrossVersionMOJOPipelineLoadTestSuite 2/2. Python: dry-run shows testPythonMojoPipeline in testPython only when enabled; running Python tests locally blocked by yurra7 (virtualenv on Homebrew Python).