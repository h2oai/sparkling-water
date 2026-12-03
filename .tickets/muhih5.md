---
id: muhih5
status: open
type: task
effort: normal
created: 2026-11-10T23:07:36Z
---
# 1.12 Rewire `py-scoring` to the scoring assembly

Step 1.12 of design/RENOVATION_PLAN.md (Phase 1 – Shrink the surface (Spark 3.5 / Scala 2.12; `./gradlew build` green after every step)).

`distPython` depends on `:sparkling-water-assembly-scoring:shadowJar` and the `apiGeneration` configuration uses `assembly-scoring` (shadow) + `api-generation` (shadow) + spark-repl, with no reference to `:sparkling-water-assembly`, so the scoring wheel never compiles `core`/`ml`. Verify: generated `src-gen` byte-identical on 3.5; `:sparkling-water-py-scoring:testPython`.

Done = the Verify condition holds; then tk note + tk close.

## Note 2026-11-10T23:07:48Z

Open question from review: does MOJOModelAPIRunner (api-generation) load any class from core/ml at generation time? Run generateMOJOApi with only assembly-scoring + api-generation on the classpath first; if it does, split api-generation before rewiring.

## Note 2026-12-03T19:59:09Z

Finding from 1.12a: `distPython` resolves the scoring assembly jar in `doFirst` but has no task dependency on `:sparkling-water-assembly-scoring:shadowJar` (it depends on the full `:sparkling-water-assembly:shadowJar`). When the scoring jar is not built yet, `:sparkling-water-py-scoring:testPython` builds a zip without `sparkling_water/sparkling_water_scoring_assembly.jar` (117 KB instead of 8.7 MB) and test collection fails with a `KeyError`. Workaround until this step: run `:sparkling-water-assembly-scoring:shadowJar` first.