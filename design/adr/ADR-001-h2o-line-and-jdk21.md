# ADR-001: H2O-3 line and JDK 21

- Status: accepted; decisions 1 and 5 superseded by [ADR-006](ADR-006-h2o-3-secure.md)
- Date: 2026-11-29
- Context documents: `design/RENOVATION_GOAL_SPARK_4.x.md` (section 1, H2O-3 availability, risks),
  `design/jdk21-spike-2026-11.md`, [ADR-005](ADR-005-supported-databricks-mode.md), `design/RENOVATION_PLAN.md`
  (steps 0.7, 4.5, 4.7, 5.12)

## Context

- Sparkling Water is pinned to open-source H2O-3 3.46.0.6, the last open-source release that supports Sparkling Water.
  `H2O.main` refuses Java versions outside 8–17.
- M1 (DBR 16.4 LTS) and M2 (DBR 18 LTS on its JDK 17 fallback, ADR-002) run JDK 17. DBR 18 LTS defaults to JDK 21
  and DBR 19 supports JDK 21 only, so M3 needs the internal backend's H2O nodes to run on Java 21.
- H2O-3 Secure, a commercial line with Java 21 support, is available to this project.
- H2O 3.46.0.6 has three ways past its Java check: the JVM properties `sys.ai.h2o.debug.allowJavaVersions` and
  `sys.ai.h2o.debug.noJavaVersionCheck`, and the H2O argument `-allow_unsupported_java`. The argument makes H2O run
  `water.JavaSelfCheck` (Unsafe, Javassist class weaving, serialization) and start only if it passes. The weaver needs
  `java.lang` opened to the unnamed module; Spark's launcher adds that to its driver and executor JVMs by default
  (`JavaModuleOptions`, Spark 3.3 through 4.1). Nothing else in H2O, XGBoost, `h2o-genmodel` or the MOJO2 runtime
  checks for a Java upper bound.
- The spike (`design/jdk21-spike-2026-11.md`) is feasibility evidence: released 3.46.0.6 on JDK 21, Spark 3.5.9,
  macOS arm64. With `-allow_unsupported_java`, GBM and GLM training, prediction, MOJO save, load and scoring, and frame
  round trips pass with H2O in the driver and in two executors. It used the `--add-exports` workaround that step 2.1b
  removes, and did not cover XGBoost, Linux, Spark 4, Databricks or the external backend.
- Sparkling Water starts H2O in three ways: internal backend workers (`InternalH2OBackend.startH2OWorker`, arguments
  built in each executor), the internal local-mode node (`startSingleH2OWorker`, in the driver), and the external
  backend's automatic mode (`hadoop jar` on YARN, where H2O node arguments go through `-J`; a Kubernetes StatefulSet
  that passes no H2O arguments). A manually started external cluster is not started by Sparkling Water.

## Decision

1. **M1–M3 target open-source H2O-3 3.46.0.6.** The H2O-3 version stays a single build property (`h2oMajorVersion`,
   `h2oBuild`).
2. **Internal backend: on Java 21 Sparkling Water passes `-allow_unsupported_java` to the H2O node it starts**, in both
   start paths. The Java version is read in the JVM that starts H2O (the executor, or the driver in local mode) and
   compared with one explicit list, today `21`; other versions above 17 still fail. Each node logs one warning that
   Java 21 is not certified for H2O-3 3.46.0.6. There is no user option.
3. **External backend: not automated.** Users running H2O nodes on Java 21 add the argument themselves: on YARN
   automatic mode through `spark.ext.h2o.extra.properties` as `-J -allow_unsupported_java`, on Kubernetes and manual
   clusters in the H2O start command. The external backend is deprioritised (goal doc), so this is documented, not
   built.
4. **No user-supplied JVM options.** Sparkling Water neither sets `sys.ai.h2o.debug.*` properties nor requires cluster
   JVM options for Java 21. It relies on the module options Spark's launcher adds by default; if a supported runtime
   does not provide them, or more options turn out to be needed, that needs a new ADR (ADR-005 decision 5).
5. **H2O-3 Secure is the planned successor**, adopted in a separate later step (5.12) once M3 works: it swaps the H2O-3
   dependency behind the same build property and drops decision 2 if Secure certifies Java 21.
6. **Verification:**
   - Step 4.5: unit test for the version list on both sides; the H2O-dependent suites, XGBoost included, on JDK 21 on
     Linux; the `H2OMOJOPipelineModel` suites on JDK 21 (they need a Driverless AI licence).
   - Step 4.7 (M3): the Databricks training suite on DBR 18 LTS and 19 with the renovated artifact and
     `JAVA_OPTIONS=''`, recording each executor's Java version, JVM options and self-check result.

## Consequences

- Training on DBR 18/19 runs H2O-3 on a Java version H2O.ai did not certify for 3.46.0.6. The self-check guards the
  low-level assumptions at every node start; it does not cover algorithms, native libraries, persistence or long runs,
  which the 4.5 and 4.7 suites and users find. The docs (step 5.9) state this for JDK 21.
- No change for M1 and M2 (JDK 17). Ordinary MOJO scoring (`H2OMOJOModel`) does not run H2O's startup check; MOJO
  pipeline scoring on JDK 21 is unverified until step 4.5.
- The docs (step 5.9) show the external-backend argument for each launcher.
- Moving to H2O-3 Secure later touches the dependency coordinates, licensing of the published artifacts and the
  release process; step 5.12 decides those, with its own ADR if the distribution model changes.
