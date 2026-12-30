# Renovation Plan: from today's tree to Spark 4.x on Azure Databricks

Start: `design/REPO_INDEX.md` (Spark 2.3–3.5, Scala 2.11/2.12, Java 8 target, javax servlet, Gradle 7.6).
Destination: `design/RENOVATION_GOAL_SPARK_4.x.md` (Azure Databricks dedicated compute; `H2OMOJOModel` deployment first,
training second; Flow UI removed, not ported).

Milestones (each is a demo on a real Azure Databricks cluster, scoring (a) before training (b)):
- **M1** – current code, Scala 2.13, Spark 3.5 → DBR 16.4 LTS (Scala 2.13 variant, JDK 17).
- **M2** – Spark 4.1 → DBR 18 LTS on its JDK 17 fallback. The port goes through Spark 4.0, which is never shipped
  (ADR-002).
- **M3** – JDK 21: Spark 4.1 → DBR 18 LTS (default JDK) and Spark 4.3 → DBR 19.
- **M4** – Spark 4.2 upstream build (no Databricks runtime ships it).

Rules for every step:
- Tracking lives in `.tickets/` (`tk ready` gives the next step; `tk start` / `tk note` / `tk close`). This file is the
  narrative; the ticket tree is the order. Keep both in sync when a step is added or dropped.
- One step = one PR, kept small for the human reviewer. A step that will lead to large code changes is split into
  ordered child tickets (`tk new ... --under <id>`) as soon as that is clear, before or during the work; the parent
  closes when its children do.
- Each step names its verification command and is done only when it passes. Whenever a step touches the build graph,
  shared Gradle logic, source-set selection or generated code, the gate is additionally
  `./gradlew build -x check -Pspark=3.5` (Phase 1–2), `-Pspark=4.0` (Phase 3 until 3.14a) or `-Pspark=4.1` (from 3.14a).
- Decisions go to `design/adr/ADR-NNN-*.md`. `∥` marks steps that may run in parallel with their neighbours.
- Scoring lane first: `utils` → `scoring` → `assembly-scoring` → `py-scoring` → Databricks demo. Training-only and
  non-Databricks work never blocks it.

---

## Phase 0 – Baseline, harness and decisions

- **0.1 Baseline build on current tree.** `./gradlew build -x check` then
  `./gradlew :sparkling-water-core:test :sparkling-water-utils:test :sparkling-water-ml:test` on JDK 11 (reference)
  and JDK 17 (target; the test JVMs get no Spark `--add-opens` flags, so failures there are expected and recorded).
  Record pass/fail per module in `design/baseline-2026-11.md`. No code changes.
- **0.2 Databricks scoring test runner.** `∥` Split into three steps:
  - **0.2a Scoring test scripts, verified locally.** `ci/databricksTests/scoring/test.scala`, `test.py`, `run_local.sh`;
    inputs via Spark conf; load `binom_model_prostate.mojo`, score `binom_model_prostate_prediction.csv` and compare with
    its expected columns, save/reload a `PipelineModel`, assert no `H2OContext`, print versions, end with
    `SCORING TEST PASSED`. Verify: `run_local.sh` green with released 3.46.0.6 scoring artifacts and Spark 3.5.x.
  - **0.2b Databricks driver script.** `run_databricks.sh` on the current `databricks` CLI: upload, install libraries on a
    dedicated cluster, run both scripts as job tasks. Workspace details are parameters. Verify: `--dry-run`, `shellcheck`.
  - **0.2c Verify on Azure Databricks.** 3.46.0.6 on DBR 16.4 LTS; result starts `design/databricks-baseline-2026-11.md`.
- **0.3 Azure Databricks baseline.** Run 0.2 and the existing `ci/databricksTests/test.scala`/`test.py` with release
  `3.46.0.6-1-3.5` on DBR 16.4 LTS (Scala 2.12). Record internal backend start time, autoscaling interaction, library
  install path. Output: `design/databricks-baseline-2026-11.md`. This is the behaviour M1–M3 must preserve.
  - **0.3a** Fixed 3-worker cluster: training tests plus machine-readable phase timings (platform and in-script) for
    scoring and training, 3 runs, baseline in `design/baseline-timings/` for future regression checks (5.1).
  - **0.3b** Autoscaling cluster: internal backend on scale-up and scale-down, with timings; feeds ADR-005. Result:
    new workers never join H2O and losing a worker with an H2O node breaks the context, so training needs fixed-size
    clusters (`design/databricks-baseline-2026-11.md`).
- **0.4 ADR-002 Support matrix.** Keep only 3.5 on `master`; drop 2.3, 2.4, 3.0–3.4 (no Databricks runtime ships 3.4).
  A 4.x minor is added to `supportedSparkVersions` only when its build is green; default follows the Databricks LTS in use.
  Verify: `design/adr/ADR-002-*.md` merged and linked from this plan. Done:
  [ADR-002](adr/ADR-002-support-matrix.md).
- **0.5 ADR-005 Supported Databricks mode.** Azure Databricks dedicated classic compute only; standard/serverless and
  Spark Connect out of scope; AWS/GCP best-effort. Verify: `design/adr/ADR-005-*.md` merged and linked from this plan.
  Done: [ADR-005](adr/ADR-005-supported-databricks-mode.md).
- **0.6 ADR-003 Flow UI + ADR-004 REPL removal contract.** Remove `ProxyStarter`, `water/webserver/jetty9/*`,
  `backend/api/*`, the `repl` module and `core`'s own Jetty 9 declarations (the version stays as a constraint).
  PySparkling and rsparkling connect to the H2O leader directly with one connection contract shared with Scala. API
  contract: `H2OContext.flowURL` and `openFlow` are deprecated and return or print a pointer to the migration guide;
  `H2OClusterInfo` loses `flowURL`; proxy-only options (`flow.proxy.*`, `client.flow.baseurl.override`,
  `proxy.login.only`, `rest.api.timeout`, AES login module, `repl.*`) are removed; options passed to H2O nodes stay.
  R on Kubernetes is dropped; rsparkling is best-effort. Replacement out of scope.
  Verify: `design/adr/ADR-003-*.md` and `ADR-004-*.md` merged and linked from this plan.
  Done: [ADR-003](adr/ADR-003-remove-flow-proxy.md), [ADR-004](adr/ADR-004-remove-repl.md).
- **0.7 ADR-001 H2O-3 line and JDK 21.** `∥` Options: 3.46.0.6 OSS + `sys.ai.h2o.debug.allowJavaVersions=21` set by
  Sparkling Water in the executor before `H2OStarter.start`; H2O-3 Secure with Java 21; external backend only on DBR 18/19.
  Needed before M3, not before M1/M2 (both run JDK 17). Ticket 4.5 is rewritten from the chosen option when this closes.
  Done: [ADR-001](adr/ADR-001-h2o-line-and-jdk21.md): 3.46.0.6 OSS with `-allow_unsupported_java` on Java 21, H2O-3 Secure
  later (5.12); evidence in `design/jdk21-spike-2026-11.md`.
  Verify: `design/adr/ADR-001-*.md` merged and linked from this plan.

## Release track – 3.46.0.11, then H2O-3 Secure 3.48.0.2

Runs now, between 1.9 and 1.10: two releases from `mm/refactoring` (Spark 3.5, Scala 2.12) before the rest of Phase 1
changes user-facing behaviour. Each release is cut on its own `rel-3.*` branch (the release plugin requires it), so
its version commits and tag never land on `mm/refactoring`.

- **R.1 MOJO2 runtime 2.9.3.** `mojoPipelineVersion` 2.8.1 → 2.9.3; check the jars still run on Java 8. Verify:
  `scoring` (DAI licence), `ml` and `py-scoring` tests = baseline.
- **R.2 H2O-3 3.46.0.11**, the last open-source build Sparkling Water can train with: 3.46.0.12 blocks MOJO and POJO
  export without H2O-3 Secure (`water.EnterpriseGate`). `h2oBuild` 6 → 11; adds two experimental GLM parameters. Verify:
  module tests = baseline, 1.2/1.3 fixtures load.
- **R.3 Drop `pkg_resources` from the PySparkling initializer.** The initializer imports `pkg_resources`, which recent
  setuptools removed, so released PySparkling fails at import (found by 0.2a). Use `importlib.metadata` in the
  `py-scoring` initializer; remove the `setuptools<80` pin from `run_local.sh`. Verify: scoring `testPython`; `run_local.sh` green.
- **R.3a Fix the flaky `local-cluster` core suites.** Executor `addFile` fetches fail intermittently with "Too large
  frame" (raw stream bytes read as a frame header), on 3.46.0.6 too. Find the root cause so the R.4 dry run runs green.
- **R.4 Release 3.46.0.11-1 (Spark 3.5)**, the last release on open-source H2O-3. Prepared on `mm/refactoring`;
  when everything is ready, `mm/refactoring` is merged into `master`, `master` into the existing `rel-3.46`, and the
  release runs from `rel-3.46`.
  - **R.4a Release prep.** `version=3.46.0.11-1-SNAPSHOT`, changelog with known issues (Spark 2.3–3.4 dropped,
    ADR-002), port `d2077ccf8`, EMR 7.x version, k8s image Java tag, Python 3.9+ env in `ci/Jenkinsfile-release`.
  - **R.4a1 EMR Terraform templates.** Pin the AWS provider (6.x rejects ClassicLink) and accept SSO session
    credentials. A real EMR run is blocked by the developer account's SCP.
  - **R.4b Maven Central via the Central Portal.** The publish scripts still call the shut-down OSSRH and ignore
    curl errors.
  - **R.4c Release-candidate tests.** PySparkling unit tests (after the local venv fix 1.11c), `integTest`, external
    backend, scoring runner.
  - **R.4d CODEOWNERS** restored and reviewed (was 5.9a).
  - **R.4e Merges** `mm/refactoring` → `master` → `rel-3.46`.
  - **R.4f Jenkins dry run** from `rel-3.46` with publishing off; build image still exists.
  - **R.4g Publish and verify:** Maven Central, PyPI, S3, GitHub release; the 0.2 scoring runner and the 0.2c
    Databricks check pass on the published artifacts.
- **R.5 ADR-006 H2O-3 Secure 3.48.** Coordinates and repository, credentials, licensing and allowed publish
  channels, Python/R client sources, certified Java versions; supersedes ADR-001 decisions 1 and 5 and step 5.12.
- **R.6 H2O-3 Secure 3.48.** Dependency swap per ADR-006: first the licensed 3.48.0.1, for development and tests
  only, then 3.48.0.2 when it is released. Verify: as R.2 on Secure, plus the 0.3 Databricks training suite on
  DBR 16.4 LTS.
- **R.7 Release 3.48.0.2-1 (Spark 3.5).** As R.4 on branch `rel-3.48`, only on the channels ADR-006 allows. Waits for
  H2O-3 Secure 3.48.0.2.

## Phase 1 – Shrink the surface (Spark 3.5 / Scala 2.12; `./gradlew build` green after every step)

Scoring lane first (1.1–1.12), then training-only removals and ports (1.13–1.18).

- **1.1 Scoring test source set.** Create `scoring/src/test` with its own Spark-only `SparkTestContext` (local
  `SparkSession`, no H2O); add `testImplementation` spark-core/sql/mllib, scalatest, junit to `scoring/build.gradle`
  with **no** dependency on `:sparkling-water-core` or its `testArchives`, so the suite compiles on 2.13 / 4.0 / JDK 21
  ahead of `core`. Move the H2O-free MOJO suites (`H2OMOJOModelSparkRuntimeIndependencyTestSuite`,
  `H2OMOJOModelParallelTestSuite`, `H2OMOJOPipelineModelTestSuite`) from `ml` to `scoring`.
  Verify: `./gradlew :sparkling-water-scoring:test` runs the moved suites.
- **1.2 Scoring persistence fixtures.** Models and `H2OMOJOModel`/`H2OMOJOPipelineModel` pipelines saved by the current
  2.12 release under `scoring/src/test/resources/sw_scoring_scala_2.12_3.46/` (same convention as
  `ml/src/test/resources/sw_mojo_scala_2.12_df_java_serde`); `CrossVersionMOJOLoadTestSuite` loads, transforms and
  round-trips them. Captured **before** any serialization-affecting change. Verify: `./gradlew :sparkling-water-scoring:test`.
- **1.3 ML persistence fixtures + audit.** Pipelines with H2O estimators/models and every collection-typed `Param`
  saved by the current release under `ml/src/test/resources/sw_ml_scala_2.12_3.46/`; `CrossVersionPipelineLoadTestSuite`;
  table of Java-serialised Scala-collection params in `design/persistence-audit.md`. Verify: `./gradlew :sparkling-water-ml:test`.
- **1.3a DAI pipeline tests run by default.** `testMojoPipeline` defaults to `true`; without a Driverless AI licence
  (`DRIVERLESS_AI_LICENSE_FILE`/`_KEY`) the `scoring`, `py-scoring` and `py` test tasks fail fast instead of skipping
  the `H2OMOJOPipelineModel` suites; `-PtestMojoPipeline=false` is the explicit opt-out. Every later
  `:sparkling-water-scoring:test` Verify therefore covers DAI pipelines.
- **1.3b DAI pipeline fixtures.** Extend the 1.2 fixtures with pipelines saved with contributions, internal
  contributions, prediction intervals and multiple outputs, before any serialization-affecting change.
- **1.4 Delete Spark 2.x.** Property files 2.3/2.4, `core/src/main/scala_spark_2.1|2.2|2.3`, `resources_spark_2.*`,
  `sparkMajorVersion <= "2.4"` branches (`ml`, `examples`, `gradle/utils.gradle`), 2.x in `ci/build.gradle`, docs.
  Verify: `./gradlew build -x check -Pspark=3.5`.
- **1.5 Delete Spark 3.0–3.4.** Property files 3.0–3.4, `utils/src/main/scala_spark_3.0…3.4`, fold 3.5 shims into
  `scala_spark_others`, `supportedSparkVersions=3.5`, CI matrix, docs. Verify as 1.4.
- **1.6 Collapse the UDF shim.** Keep `ai.h2o.sparkling.sql.functions.udf` and `org.apache.spark.sql.expose.SparkUserDefinedFunction`
  as one copy in `utils/src/main/scala_spark_others`. Do **not** switch the 12 call sites to the public
  `functions.udf(f, dataType)`: it throws unless `spark.sql.legacy.allowUntypedScalaUDF` is set (Spark ≥ 3.0) and the
  call sites return dynamic `StructType` rows. Verify: `:sparkling-water-scoring:test :sparkling-water-ml:test`.
- **1.7 Replace the RowEncoder shim.** `ExpressionEncoder(schema)`/`Encoders.row`; delete per-version `RowEncoder.scala`.
  After this `utils` has no version-specific `scala_spark_<X.Y>` dirs; `scala_spark_others` remains with the shared shims.
  Verify: core + ml tests + build gate.
- **1.8 ScalaTest 3.2.x, all modules.** One PR: scalatest 3.2.19, `scalatestplus-junit`, junit 4.13.2 in `build.gradle`
  (`scalaTestVersion` is a single root property and `utils`/`macros` tests depend on `core`'s test jar, so modules cannot
  migrate separately); migrate every `org.scalatest.junit.JUnitRunner`, `FunSuite`, `Matchers` import (~100 files, one or
  two lines each). Verify: `./gradlew test`.
- **1.8a Runner-less suites.** `JSONDataFrameSerializerTestSuite` (`utils`) gets its `@RunWith(JUnitRunner)` and runs;
  `DataExchangeTestSuite` (`core`) stays off until 2.7a.
- **1.9 Collections compat: `utils`, `extensions`, `scoring` main sources.** Add `scala-collection-compat`;
  `JavaConverters` → `scala.jdk.CollectionConverters`; procedure syntax, `WrappedArray`/`Traversable`/`Stream`;
  explicit `.toSeq` where 2.13 would copy an `Array` into an immutable `Seq`. `failOnScalaWarnings()` keeps the three
  modules' main sources warning-free. Verify: `compileScala` of the three modules with `-Xfatal-warnings` (pre-existing
  unrelated warnings are fixed or excluded in the same PR), then their tests; a 2.13 probe compile has no warnings.
- **1.10 Code-generation templates 2.13-ready.** Apply 1.9's rules in `api-generation/.../scala/*Template.scala`;
  regenerate; diff of `src-gen` reviewed. Verify: `:sparkling-water-ml:generateApi :sparkling-water-scoring:generateApi build`.
- **1.11 Fix unsafe params.** Store "needs JSON" params from the 1.3 audit as JSON/arrays via the Spark ML paramMap;
  keep reading the old form. Verify: both `CrossVersion*` suites + scoring + ml tests.
- **1.12 Rewire `py-scoring` to the scoring assembly.** `distPython` depends on `:sparkling-water-assembly-scoring:shadowJar`
  and the `apiGeneration` configuration uses `assembly-scoring` (shadow) + `api-generation` (shadow) + spark-repl, with no
  reference to `:sparkling-water-assembly`, so the scoring wheel never compiles `core`/`ml`. Verify: generated `src-gen`
  byte-identical on 3.5; `:sparkling-water-py-scoring:testPython`.
- **1.13 Remove the REPL module** (ADR-004). `settings.gradle`, the root project lists, `core`/`utils`/`assembly`/`dist`
  references, `H2OConf` interpreter options and defaults, `spark.ext.h2o.repl.*`, `spark.repl.class.outputDir` in
  `checkSparkConf`, delete `core/.../backend/api/scalainterpreter/*` and its tests (they import the repl) and its
  registration in `SparklingWaterJettyHelper`, the dummy `/3/scalaint` handler in `extensions`, REPL docs.
  Verify: `./gradlew :sparkling-water-core:test` + build gate.
- **1.14 Remove the driver Flow proxy and servlets** (ADR-003). Delete `ProxyStarter`, `water/webserver/jetty9/*`, the
  rest of `backend/api/*`, the proxy-only options and their `PROP_*` definitions, the Jetty declarations in
  `core/build.gradle` (keep `jettyVersion` as a constraint; check the resolved Jetty in the assembly). Change every
  `H2OContext` use of the proxy address: `flowURL`/`openFlow` deprecated, `toString`, `H2OClusterInfo`, its providers,
  status stores and the UI page. PySparkling and rsparkling connect through the shared connection contract (endpoint,
  credentials, TLS). Delete proxy-only tests and proxy cases, keep direct node auth tests, add Python client tests for
  custom JKS, `auto.flow.ssl`, login and a context path. Verify: `:sparkling-water-core:test :sparkling-water-core:integTest
  :sparkling-water-py:testPython`; a test asserts no proxy listener starts while the local H2O REST server works.
  rsparkling (`:sparkling-water-r:test`) is best-effort.
- **1.15 Remove the rest of the Flow exposure** (ADR-003). `AzureDatabricksUtils` loses `relativeFlowURL` and the 9009
  port; examples replace `h2o.cluster().shutdown()` with `hc.stop()`/`spark.stop()`; docs. Verify:
  `:sparkling-water-core:test :sparkling-water-py:testPython`.
- **1.16 log4j2 test config.** Replace `core/src/test/resources/log4j.properties` and the other modules' test logging
  config with log4j2. Verify: `:sparkling-water-core:test :sparkling-water-ml:test` (no "log4j:WARN" output).
- **1.17 Collections compat: `core`, `ml` main sources.** Same rules as 1.9. Verify: `:sparkling-water-core:test :sparkling-water-ml:test`.
- **1.18 Collections compat: `api-generation`, `examples`, `benchmarks`, `doc`, all test sources.** Verify: build gate + `./gradlew test`.

## Phase 2 – Toolchain and M1 (Scala 2.13 on Spark 3.5 → DBR 16.4 LTS)

Scoring lane (2.1a–2.5), then training lane (2.1b, 2.6–2.8). 2.1a and 2.2 need nothing from Phase 1 and may run in
parallel with it (`tk ready muhem3`); 2.1 waits on 1.13–1.15 (no build file migrated only to be deleted); 2.3 waits on
1.9 and 1.10.

- **2.1a Spark Java 17 module flags for test JVMs.** Add Spark's `--add-opens` options (the list in Spark's
  `JavaModuleOptions`) as `jvmArgs` of the `test`, `integTest` and `bench` tasks in `gradle/sparkTest.gradle` and
  `gradle/scala.gradle`, only when the test JVM is 17 or newer (baseline 0.1: every Spark suite aborts on JDK 17 without
  them). Verify: `:sparkling-water-utils:test :sparkling-water-scoring:test` on JDK 17 match the JDK 11 baseline;
  `core` on JDK 17 is verified in 2.1b (its `H2OContext` also needs the `sun.net.www` handlers gone).
- **2.2 Separate JDK toolchain from bytecode target.** New properties `javaToolchainVersion=17` (global) and
  `bytecodeTargetVersion` (8 in `gradle-spark3.5.properties`, 17 for 4.x files) replacing the dual use of
  `minSupportedJavaVersion` in `gradle/scala.gradle`; scalac `-release`, javac `--release`; CI images `eclipse-temurin:17`.
  Verify: `./gradlew clean build -x check -Pspark=3.5` on JDK 17, class files report major version 52.
- **2.1 Gradle 8.x.** Wrapper 8.10+, shadow 8.x, `gradle-use-python` 4.x, spotless 6.x, docker plugin 9.x, release 3.x.
  Needs 1.13–1.15. Verify: `./gradlew build -x check`, `distPython`, `spotlessCheck`.
- **2.3 Spark 3.5 / Scala 2.13: `macros`, `utils`, `api-generation`, `scoring`.** `scalaTestVersions['2.13']`, 2.13
  `scalaVersion` set to the patch DBR 16.4 LTS ships (recorded in `gradle-spark3.5.properties`); `-Ymacro-annotations`
  replaces macro-paradise in `gradle/scala.gradle` for 2.13 (`scoring`'s `generateApi` builds `api-generation`, so it
  must be on 2.13 here). Verify: `./gradlew :sparkling-water-scoring:test -Pspark=3.5 -PscalaVersion=2.13.<dbr>`.
  Needs 1.9 and 1.10.
- **2.4 Spark 3.5 / Scala 2.13: scoring artifacts.** `assembly-scoring` shadow jar and `py-scoring` wheel with `_2.13`
  artifact names; `scoring-package` POM artifact id. Verify: `:sparkling-water-assembly-scoring:shadowJar
  :sparkling-water-py-scoring:distPython -Pspark=3.5 -PscalaVersion=2.13.<dbr>`.
- **2.4a DAI pipeline scoring in the Databricks runner.** The 0.2 runner scores the DAI pipeline fixtures too; the
  licence comes from a Databricks secret and its absence fails the run. M1a, M2a, M3a and 5.1 inherit it.
- **2.4b Local runner on the Scala 2.13 REPL.** Check that `spark-shell -i` still stops at the first failure (true on
  Scala 2.12.18), so the marker check in `run_local.sh` stays sound; otherwise wrap the test scripts in one method.
- **2.5 M1a: scoring on Azure Databricks.** 2.4 jar + wheel on DBR 16.4 LTS (Scala 2.13) through the 0.2 runner with the
  1.2 fixtures. **Milestone M1a.**
- **2.1b Remove JDK-internal URL handlers.** `RestCommunication.resolveUrl` uses `sun.net.www.protocol.http(s).Handler`;
  on JDK 17 (DBR 16.4) the internal backend fails without `--add-exports` (found by 0.3a). Verify includes
  `:sparkling-water-core:test` on JDK 17 matching the JDK 11 baseline (moved from 2.1a).
- **2.6 Spark 3.5 / Scala 2.13: `extensions`, `core`.** Verify: `:sparkling-water-core:test` with the 2.3 flags.
- **2.7 Spark 3.5 / Scala 2.13: `ml`, `examples`, `py`/`r`, `package`, `assembly` (`_2.13` artifact names).**
  Verify: `./gradlew test -Pspark=3.5 -PscalaVersion=2.13.<dbr>`.
- **2.7a Re-enable `DataExchangeTestSuite`.** Off since 2020; with the runner back 82 of 462 Spark ↔ H2OFrame round
  trips fail (stale Boolean → byte cast in the expected frame, nullable Boolean/byte row counts, EOFs). Decide the
  per-type contract, then enable it.
- **2.7b Long precision in the external backend.** `ChunkAutoBufferReader` writes longs through
  `NewChunk.addNum(double)`, so values above 2^53 are rounded; test the round trip, then use `addNum(long, 0)`.
- **2.8 M1b: training on Azure Databricks.** Full `_2.13` assembly + wheel, `ci/databricksTests`, 1.3 fixtures load.
  Output: update `design/databricks-baseline-2026-11.md`. **Milestone M1.**

## Phase 3 – Spark 4.0 port, then Spark 4.1 → M2 (DBR 18 LTS, JDK 17)

Spark 4.0 is the porting step: each module is first made to compile and pass on `-Pspark=4.0`, which is never added to
`supportedSparkVersions`, released or run in CI (ADR-002). Spark 4.1 is what M2 ships. Scoring lane (3.1–3.7,
blocking), then training lane (3.8–3.16, does not block scoring).

- **3.1 `gradle-spark4.0.properties`** (Spark 4.0.0, Scala 2.13.16, bytecode target 17, Python 3.12, no
  `databricksVersion`); porting only, never in `supportedSparkVersions`. Verify: `./gradlew help -Pspark=4.0`.
- **3.2 `macros`, `utils` on 4.0.** `hiveClassesArePresent`; 4.x copy of `expose.SparkUserDefinedFunction` (constructor takes
  `Option[Encoder[_]]`) next to the 3.5 one; cut `utils`'s test dependency on `:sparkling-water-core`/`testArchives` by
  moving the one `TestUtils` helper into `utils/src/test` (`getLocalDir` needs no change: `SparkConf` extends
  `ReadOnlySparkConf`). Verify: `-Pspark=4.0 :sparkling-water-utils:test`.
- **3.3 `api-generation`, `scoring` on 4.0.** `GenericRowWithSchema`/`ExpressionEncoder` usage in `H2OMOJOPrediction*`,
  `DefaultParams{Reader,Writer}` SparkSession overloads, ANSI-mode conversions; regenerate scoring API.
  Verify: `:sparkling-water-scoring:test -Pspark=4.0` with `spark.sql.ansi.enabled=true`.
- **3.4 `assembly-scoring` on 4.0.** Exclusions re-derived from the 4.0 dependency tree; `bin/check-duplicate-classes.sh`
  committed. Verify: `:sparkling-water-assembly-scoring:shadowJar -Pspark=4.0` + the checker; 3.5 still green.
- **3.5 `py-scoring` on 4.0** (Python 3.12). Verify: `:sparkling-water-py-scoring:testPython -Pspark=4.0`.
- **3.5a `gradle-spark4.1.properties` + scoring lane on 4.1.** Spark 4.1.0, Scala 2.13.16 (the DBR 18 LTS patch),
  bytecode target 17, Python 3.10–3.12, `databricksVersion=18.x-scala2.13`; `macros`, `utils`, `api-generation`,
  `scoring`, `assembly-scoring`, `py-scoring` on `-Pspark=4.1`, cross-minor shims only. Verify:
  `:sparkling-water-scoring:test :sparkling-water-py-scoring:testPython -Pspark=4.1`.
- **3.6 M2a: MOJO scoring on Azure Databricks.** 3.5a jar + wheel through the 0.2 runner with the 1.2 fixtures on a DBR
  18 LTS dedicated cluster switched to its JDK 17 fallback. **Milestone M2a.**
- **3.7 `extensions` on 4.0.** Verify: module test.
- **3.8 `core` – Spark UI tab sources per Spark line.** Move `SparklingWaterInfoPage`, `SparklingWaterUITab`,
  `CrossSparkUtils` implementations into `core/src/main/scala_spark_3.5` (javax) and `scala_spark_others` (jakarta);
  keep the `headerSparkPage` reflection shim; H2O-side `javax` contract untouched (`extensions` keeps `compileOnly
  servlet-api`, assembly keeps excluding it). Verify: `:sparkling-water-core:test -Pspark=3.5` green; the 4.0 run is 3.9.
- **3.9 `core` – internal backend on 4.0.** RPC/scheduler private APIs (`RpcEnv`, `ThreadSafeRpcEndpoint`,
  `CoarseGrainedSchedulerBackend`). Verify: `-Pspark=4.0 :sparkling-water-core:test` incl. `H2OContextTestSuite`; no
  `javax.servlet` import outside `extensions`.
- **3.10 `core` – Kubernetes external backend on fabric8 7.x.** `K8sExternalBackendClient`, `K8sHeadlessService`,
  `K8sH2OStatefulSet`. Verify: core compiles on 3.5 and 4.0; K8s unit tests.
- **3.11 `core` – external backend rest + `DefaultParams*` SparkSession overloads.** Verify: core tests, external backend suite.
- **3.12 `ml` on 4.0** (+ regenerate). Verify: `:sparkling-water-ml:test -Pspark=4.0`, ANSI on.
- **3.13 `examples`, `benchmarks`, `doc` on 4.0.** Verify: `./gradlew build test -Pspark=4.0`.
- **3.14 Full `assembly` + `assembly-extensions` on 4.0.** Exclusions, checker. Verify:
  `:sparkling-water-assembly:shadowJar -Pspark=4.0` + checker; `./gradlew build -Pspark=3.5` still green.
- **3.14a Full tree on 4.1; advertise 4.1; delete the 4.0 property file.** `supportedSparkVersions=3.5 4.1`, assembly
  exclusions re-derived from the 4.1 tree; `gradle-spark4.0.properties` goes. Verify: `./gradlew build test -Pspark=4.1`
  + checker; `./gradlew build -Pspark=3.5` still green.
- **3.15 PySparkling on 4.1** (Python 3.12). Verify: `:sparkling-water-py:testPython -Pspark=4.1`.
- **3.16 M2b: training on Azure Databricks.** DBR 18 LTS dedicated cluster on its JDK 17 fallback, `ci/databricksTests`,
  1.3 fixtures; Spark UI tab renders. Flip the `spark=4.1` default (ADR-002). **Milestone M2.**

## Phase 4 – JDK 21 and Spark 4.3 → M3 (DBR 18 LTS / 19, JDK 21)

- **4.1 `gradle-spark4.3.properties` + scoring lane build.** `macros`, `utils`, `api-generation`, `scoring`,
  `assembly-scoring`, `py-scoring` on `-Pspark=4.3`; cross-minor shims only (`headerSparkPage` gains a parameter).
  Verify: `:sparkling-water-scoring:test :sparkling-water-py-scoring:testPython -Pspark=4.3`.
- **4.2 M3a: scoring on JDK 21.** `scoring` + `py-scoring` need no H2O node. Verify: scoring tests with
  `-PjavaToolchainVersion=21` (the test JVM reports 21); 0.2 runner with the 1.2 fixtures on DBR 18 LTS (default JDK)
  and 19. **Milestone M3a.**
- **4.3 Full-tree build on 4.3; advertise.** `./gradlew build test -Pspark=4.3`; add 4.3 to `supportedSparkVersions`.
- **4.4 Cross-minor guard test.** Each artifact refuses the other minor (4.1 vs 4.3). Verify: new test in `core`.
- **4.5 JDK 21 for training per ADR-001.** Internal backend: both start paths add `-allow_unsupported_java` when the
  Java major version of the JVM starting H2O is in one explicit list (`21`), and log one warning; no user option, no JVM
  options. Unit test for the list on both sides; H2O-dependent suites, XGBoost included, on JDK 21 on Linux;
  `H2OMOJOPipelineModel` suites on JDK 21 (licence). Verify: `./gradlew test -Pspark=<v> -PjavaToolchainVersion=21` for
  4.1 and 4.3, with the test JVM reporting Java 21.
- **4.6 PySparkling on 4.3.** Verify: `:sparkling-water-py:testPython -Pspark=4.3`.
- **4.7 M3b: training on Azure Databricks.** DBR 18 LTS (default JDK 21) and 19 dedicated clusters, `ci/databricksTests`, renovated
  artifact with `JAVA_OPTIONS=''`; record each executor's Java version, JVM options and H2O self-check (ADR-001). **Milestone M3.**

## Phase 5 – Breadth, CI, docs, release

- **5.1 Azure Databricks CI job.** `ci/Jenkinsfile-databricks` rewritten for Azure and the current CLI; reads
  `databricksVersion` per property file; matrix over 16.4 LTS (2.13), 18 LTS (JDK 17 and 21), 19; scoring runner + full
  tests; dedicated access mode in the cluster JSON.
- **5.2 Spark 4.2 upstream build** (M4, lower priority: no Databricks runtime ships 4.2). Property file + `-Pspark=4.2`
  build and tests on standalone; 1.2 fixtures load in the 4.2 scoring suite; guard test extended so the 4.2 artifact
  refuses 4.1/4.3; CI entry.
- **5.3 Databricks on AWS/GCP.** `AzureDatabricksUtils` → `DatabricksUtils` keyed on
  `spark.databricks.clusterUsageTags.clusterId`; unit test with synthetic `SparkConf`s; one manual run on AWS. Best-effort.
- **5.4 rsparkling** on 4.x with sparklyr ≥ 1.9. Lowest priority, best-effort; R on Kubernetes is not supported (ADR-003).
- **5.5 Standalone Spark 4.x CI matrix** with `integTest`/`integTestPython`.
- **5.6 Kubernetes images** for 4.x with `integTest` on K8s.
- **5.7 EMR templates** for the first EMR release that ships a supported Spark minor (EMR 8.x ships 4.0, which is not
  shipped).
- **5.7a Spark 3.5 on EMR 7.x.** `gradle-spark3.5.properties` still names `emr-6.10.0` (Spark 3.3.1); move the
  benchmarks and EMR templates to an EMR 7.x release that ships Spark 3.5.
- **5.8 YARN external backend** launcher on 4.x.
- **5.9 Docs.** `migration_guide.rst` 3.46→4.x incl. Flow/REPL removal and `flowURL` behaviour; Azure Databricks pages
  updated with dedicated-mode, MOJO deployment and autoscaling notes; README badges; `REPO_INDEX.md` refresh.
- **5.9a CODEOWNERS.** Moved to R.4d.
- **5.9b Spark version support table.** One source (e.g. `gradle.properties`) for the Spark minor →
  deprecated/unsupported table now kept in both core and py-scoring `SparkVersionSupport`.
- **5.10 Release.** Version suffixes `-4.1/-4.2/-4.3`, Maven `_2.13`, PyPI `h2o_pysparkling_4.x` and
  `h2o_pysparkling_scoring_4.x`, S3 layout.
- **5.11 Research: elastic H2O (placeholder).** Whether newer Spark (decommissioning, dynamic allocation, stage-level
  scheduling) or Databricks autoscaling controls let the internal backend follow a changing cluster, which 0.3b showed
  it cannot; reuse the `SUITE=autoscale` probe. Outcome: keep fixed-size clusters, or follow-up tickets.
- **5.12 H2O-3 Secure and Java 21** (ADR-001, ADR-006). The move to Secure itself is R.5–R.7; what is left here is
  dropping `-allow_unsupported_java` if Secure certifies Java 21, expected in 3.48.0.2. Not needed if that is confirmed
  before step 4.5. Verify: 4.5 suites and the Databricks training suite on the Secure build.

## Done when

All "Definition of done" items in `design/RENOVATION_GOAL_SPARK_4.x.md` §6 pass and every ticket under the
renovation epics is closed.
