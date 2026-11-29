---
id: gunwe5
status: open
type: task
effort: normal
created: 2026-11-10T23:07:36Z
---
# 1.15 Remove the rest of the Flow exposure

Step 1.15 of design/RENOVATION_PLAN.md (Phase 1 – Shrink the surface (Spark 3.5 / Scala 2.12; `./gradlew build` green after every step)).

(ADR-003). `AzureDatabricksUtils` loses `relativeFlowURL` and the 9009 port; examples replace `h2o.cluster().shutdown()` with `hc.stop()`/`spark.stop()`; docs. Verify: `:sparkling-water-core:test :sparkling-water-py:testPython`.

Done = the Verify condition holds; then tk note + tk close.

## Note 2026-11-28T22:21:56Z

ADR-003: PySparkling gets flowURL/openFlow that throw too, so Scala, Python and R match; H2OClusterInfo also loses localClientIpPort; toString drops the Flow hint.

## Note 2026-11-29T00:29:15Z

Review of PR 5778: flowURL/openFlow are deprecated (warning + migration-guide message), not throwing; the H2OContext/H2OClusterInfo/UI-page part moved to 1.14 so each step stays green.