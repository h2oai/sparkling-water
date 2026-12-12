---
id: pizic9
status: closed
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

## Note 2026-12-12T00:30:56Z

mojoPipelineVersion 2.9.3. Jars are Java 8 bytecode (major 52). Transitive bumps bundled unshaded in assembly and assembly-scoring: commons-lang3 3.12.0->3.17.0, commons-text 1.10.0->1.13.1, commons-collections4 4.4->4.5.0, opencsv 5.7.1->5.11.2, beanutils 1.9.4->1.11.0, logging 1.2->1.3.5; before, lang3/text/collections4 equalled Spark 3.5's copies. On real Spark 3.5.9 (spark-shell --jars assembly-scoring) Spark's commons-lang3 3.12.0 wins and MOJO2 2.9.3 scores prostate (380 rows), Shapley with contributions (15) and multi-output (10) pipelines like 2.8.1. No public MOJO2 changelog found. Verify JDK 11 with DAI licence: scoring 69/69, ml 338 (7 XGBoost) = baseline. py-scoring testPython not run locally (yurra7).