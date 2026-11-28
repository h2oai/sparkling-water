# ADR-005: Supported Databricks mode

- Status: accepted
- Date: 2026-11-28
- Context documents: `design/RENOVATION_GOAL_SPARK_4.x.md` (section 1 and risks), `design/databricks-baseline-2026-11.md`
  (0.2c, 0.3a, 0.3b), [ADR-002](ADR-002-support-matrix.md), `design/RENOVATION_PLAN.md` (step 0.5)

## Context

The primary objective of the renovation is Sparkling Water on Azure Databricks, with `H2OMOJOModel` scoring first and
training with the internal backend second. Databricks offers several compute modes, and Sparkling Water cannot run in
all of them:

- **Standard (shared) access mode** forbids RDD APIs and `sparkContext` in Scala, and uses Spark Connect on recent
  runtimes. JAR and Maven libraries need an admin to add them to an allowlist. From DBR 19 it rejects driver and
  executor JVM options, `spark.jars` and `spark.files`.
- **Serverless compute** supports only Spark Connect APIs: no RDDs, no Maven coordinates, no compute-scoped libraries,
  and JARs only as job tasks.
- Sparkling Water depends on what both modes take away: `SparkContext` (starting H2O in executors over Spark RPC,
  distributing MOJOs with `addFile`), RDD-pinned conversions, and Py4J `_jvm` access in PySparkling, including the
  scoring wrappers. Not starting H2O does not make scoring Spark Connect compatible.
- **Dedicated (single user) access mode on classic compute** runs classic Spark. The 3.46.0.6 baseline passes there on
  DBR 16.4 LTS: scoring, training on a fixed-size cluster, and installation as Maven and PyPI cluster libraries
  (0.2c, 0.3a).
- **Autoscaling** does not work with the internal backend (0.3b): the H2O cloud is fixed at `H2OContext.getOrCreate`,
  workers added later are never used, and removing a worker that hosts an H2O node breaks the context.
- **Databricks on AWS and GCP** offers the same modes, but `AzureDatabricksUtils` detects Azure only
  (`spark.databricks.cloudProvider == Azure`), and nothing has been tested there.
- On JDK 17 the released internal backend needs `--add-exports` for JDK-internal URL handlers (0.3a); step 2.1b
  removes that need.

## Decision

1. **The supported mode is Azure Databricks, classic compute, dedicated access mode.** A Databricks Runtime is
   supported when its Spark minor is supported by ADR-002 (necessary) and the Databricks CI job (decision 7) passes on
   it (sufficient), since each runtime also fixes its own Scala and JDK versions. Scoring and training are tracked
   separately per runtime: a runtime can be supported for scoring before training (milestones M1–M3). Today that is
   DBR 16.4 LTS for both. Sparkling Water is installed as cluster libraries: the Maven or jar artifact for Scala, the
   PyPI wheel for Python. All-purpose and job clusters are both supported.
2. **Out of scope:** standard (shared) access mode, serverless compute, Spark Connect (including Databricks Connect
   clients) and the `spark.api.mode=connect` PySpark client. No work goes into making Sparkling Water run there, and
   new code adds no private Py4J accesses (`_jvm`, `_java_obj` and similar).
3. **Training with the internal backend needs a fixed-size cluster (autoscaling off)**, with `H2OContext` started
   after all workers are up. Databricks runs one executor per worker and the internal backend starts at most one H2O
   node per executor, so the H2O cloud has at most as many nodes as workers (fewer if `numH2OWorkers` caps it). Elastic
   H2O is a research item (step 5.11). The external backend is out of scope of this ADR: it is neither supported nor
   tested on Databricks, and supporting it needs its own ADR.
4. **Scoring (`H2OMOJOModel`, `H2OMOJOPipelineModel`) has no H2O cloud-size requirement**, since it starts no H2O
   nodes and needs no `H2OContext`. Supported today: `H2OMOJOModel` on fixed-size clusters, as measured in 0.2c.
   Expected to work but not yet verified: scoring on autoscaling clusters and `H2OMOJOPipelineModel`; they become
   supported when the CI job (decision 7) covers them.
5. **The supported setup must not need cluster JVM options.** The `--add-exports` flags are a workaround for the
   3.46.0.6 release only; step 2.1b removes the cause. A new requirement for JVM options needs a new ADR.
6. **Databricks on AWS and GCP is best-effort:** expected to work in the same mode, not tested in CI, and fixed when
   reported. Detecting them (`AzureDatabricksUtils`) is step 5.3.
7. **The Azure Databricks CI job (step 5.1) tests exactly this mode**: dedicated classic job clusters on each supported
   DBR, scoring and training suites, with timings compared to `design/baseline-timings/`.

## Consequences

- The user docs (step 5.9) state the supported mode prominently: dedicated access mode, classic compute, a
  fixed-size cluster for training, and that standard, serverless and Spark Connect are not supported.
- Each milestone (M1–M3) is verified on Azure Databricks in this mode only, with the runners in `ci/databricksTests`.
- Databricks steers users towards standard and serverless compute, so the supported audience will shrink over time. A
  scoring-only path that works without RDDs, Spark RPC or Py4J could run on standard compute; it is a possible future
  goal and needs its own ADR.
- AWS and GCP users get no guarantee until a CI job covers them.
- Decision 5 is checked, not assumed: after step 2.1b the CI job runs training on the renovated artifact with
  `JAVA_OPTIONS=''`, and `ci/databricksTests/run_databricks.sh` stops adding the `--add-exports` workaround by default
  (it stays available for runs against the 3.46.0.6 release).
