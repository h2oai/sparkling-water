---
id: pizic9
status: open
type: chore
effort: normal
created: 2026-12-12T00:04:13Z
---
# R.1 MOJO2 runtime 2.9.3

Step R.1 of design/RENOVATION_PLAN.md (Release track).

`mojoPipelineVersion` 2.8.1 → 2.9.3 in `gradle.properties` (`mojo2-runtime-api`/`-impl` 2.9.3 are on Maven Central).
Check the bytecode level of the 2.9.3 jars: Sparkling Water still targets Java 8 (`minSupportedJavaVersion=1.8`); if
2.9.x needs a newer Java, record it in the changelog and in R.4's release notes. Read the MOJO2 2.8.2–2.9.3 release
notes for API or behaviour changes used by `H2OMOJOPipelineModel`.

Verify (DAI licence present): `:sparkling-water-scoring:test` (69, incl. the `H2OMOJOPipelineModel` suites and the 1.2
fixtures), `:sparkling-water-ml:test` = baseline, `:sparkling-water-py-scoring:testPython` where it runs.

Done = the Verify condition holds; then tk note + tk close.