---
id: gunwe5
status: open
type: task
effort: normal
created: 2026-11-10T23:07:36Z
---
# 1.15 Remove Flow exposure from the public API and UI

Step 1.15 of design/RENOVATION_PLAN.md (Phase 1 – Shrink the surface (Spark 3.5 / Scala 2.12; `./gradlew build` green after every step)).

`flowURL`/`openFlow` throw per ADR-003 in Scala, Python, R; `H2OClusterInfo` and `SparklingWaterInfoPage` lose the Flow link; `AzureDatabricksUtils` loses proxy-URL logic; docs and examples. Verify: `:sparkling-water-core:test :sparkling-water-py:testPython :sparkling-water-r:test`.

Done = the Verify condition holds; then tk note + tk close.

## Note 2026-11-28T22:21:56Z

ADR-003: PySparkling gets flowURL/openFlow that throw too, so Scala, Python and R match; H2OClusterInfo also loses localClientIpPort; toString drops the Flow hint.