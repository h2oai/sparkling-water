---
id: sikis4
status: open
type: bug
effort: easy
created: 2026-12-09T20:04:40Z
---
# 1.11d H2OMOJOPipelineModel: pipelines sharing a uid share one scoring backend

`H2OMOJOPipelineCache` keys the scoring backend (`MojoPipeline`) by the model uid alone (`H2OMOJOPipelineModel.scala`,
`mojoPipeline` and the two contribution pipelines). `createFromMojo(stream|path, uid, ...)` takes the uid from the
caller, and `load` restores the saved one, so two pipelines with the same uid in one JVM silently score with whichever
MOJO was cached first, e.g. two saved versions of the same model loaded on one Databricks cluster. Found in 1.3b, where
fixtures created with uid `pipeline.mojo` scored with the wrong MOJO (`Column 'sepal_len' was not found`).
`createFromMojo(path)` uses `Identifiable.randomUID` and is safe.

Fix: key the cache by uid and MOJO identity (e.g. the `SparkFiles` name, which `setMojo` makes unique per copy), or
reject a second, different MOJO under a cached uid. Check `H2OMOJOModel`'s cache (`H2OMOJOCache`) for the same issue.

Verify: a test that creates two different pipelines with the same uid scores each with its own MOJO; fails today.