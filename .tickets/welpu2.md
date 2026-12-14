---
id: welpu2
status: closed
type: chore
effort: normal
created: 2026-12-12T00:04:13Z
---
# R.2 H2O-3 3.46.0.11

Step R.2 of design/RENOVATION_PLAN.md (Release track).

`h2oBuild` 6 → 11 in `gradle.properties` (3.46.0.11 is the last open-source H2O-3 build Sparkling Water can train with; 3.46.0.12 blocks MOJO export, see notes; all 20
`ai.h2o` artifacts the build uses exist on Maven Central). Also check: the H2O Python wheel
(`py/build.gradle` `h2oPythonWheelPackageLocation`, S3 `h2o-release`) and the R package for 3.46.0.11 exist; the
external backend's H2O driver / extended jar for 3.46.0.11; `ParameterResolver`/generated params still match H2O's
schemas (`generateApi` diff reviewed); doc pages that name 3.46.0.6.

Verify: `./gradlew build -x check`; `core`, `ml`, `scoring`, `utils`, `extensions` tests = baseline
(design/baseline-2026-11.md); the 1.2/1.3 persistence fixtures still load (`CrossVersion*` suites).

Done = the Verify condition holds; then tk note + tk close.

## Note 2026-12-12T00:14:47Z

Found during R.1 (2026-12-11): h2o.ai blog 'Changes coming to H2O-3 open source' (2026-08-12, https://h2o.ai/blog/2026/changes-coming-to-h2o-3-open-source/) says that from 3.46.0.12 the MOJO runtime, Hadoop, Kubernetes deployment and Sparkling Water are scheduled to leave the open-source distribution channels, and that Sparkling Water is locked to 3.46.0.6. Checked on Maven Central: all 20 ai.h2o artifacts SW uses exist at 3.46.0.12 with near-identical jar sizes (h2o-ext-mojo-pipeline, h2o-genmodel, persist-hdfs, hive included); the H2O Python wheel rel-3.46.0/12 exists on S3. Still to check in R.2: Hadoop h2odriver / extended jar for the external backend, the R package, and with the user whether releasing SW on 3.46.0.12 fits the announced channel removal.

## Note 2026-12-12T01:04:25Z

Decision (user, 2026-12-11): ignore the blog announcement; build and release on the 3.46.0.12 artifacts published on Maven Central.

## Note 2026-12-12T01:27:46Z

Progress 2026-12-11 (session paused; branch mm/chore/h2o-3.46.0.12, uncommitted: gradle.properties h2oBuild=12, CLAUDE.md H2O pin line, ticket notes). Done: S3 checks (release zip, Rjar/h2o.jar, Python wheel, R package exist; Hadoop driver zips 403 -> noted on novup7). generateApi diff 3.46.0.6 -> 3.46.0.12: only GLM changes (new params control_variables, remove_offset_effects; new output scoring_history_unrestricted_model) in Scala, Python and R; backend conf files only reordered. Risk to check: generated H2OGLMMOJOModel throws AssertionError under spark.testing when scoring_history_unrestricted_model is missing, so GLM MOJOs saved by 3.46.0.6 (1.2 fixtures) may fail in tests. Next: rerun ./gradlew build -x check testClasses integTestClasses benchClasses + utils/extensions/scoring/core/ml tests (run was interrupted), compare with baseline, then commit + PR.

## Note 2026-12-12T03:07:20Z

BLOCKER (2026-12-11): h2o-core 3.46.0.12 adds water.EnterpriseGate: MOJO export (ModelsHandler.fetchMojo/exportMojo, ModelMojoWriter.writeTo) and POJO download (fetchJavaCode, AssemblyHandler.toJava, Model.toJava) throw 'H2O-3 SECURE REQUIRED' (REST 412) unless H2O's test-harness class water.runner.H2ORunner is on the classpath; no licence/property switch. Sparkling Water fetches the MOJO after every fit, so training fails: ml 233 failures (224x 412 MOJO export) at h2oBuild=12; utils 35, extensions 6, scoring 69 pass; core 215 with 3 failures (2 REPL baseline + notify_local 'Too large frame' local-cluster flake). Not bypassing the gate (licensing control). 3.46.0.11 has no EnterpriseGate; its Maven artifacts, release zip, Rjar, R package, Python wheel, cdh6.3/cdp7.2 driver zips exist (hdp3.1 403). Decision needed from user: 3.46.0.11 instead, skip to Secure, or other.

## Note 2026-12-12T03:16:20Z

Decision (user, 2026-12-11): use 3.46.0.11 instead of 3.46.0.12. generateApi output for 3.46.0.11 is identical to 3.46.0.12 (same GLM additions).

## Note 2026-12-12T04:02:36Z

Verified at 3.46.0.11 (JDK 11, Spark 3.5.9): utils 35/0, extensions 6/0, scoring 69/0, ml 338 with 7 XGBoost failures (baseline), core 215 with the 2 REPL baseline failures plus intermittent 'Too large frame' failures in the local-cluster suites ConfigurationPropertiesTestSuite_HttpHeadersOnNode / _SetNotifyLocalViaNodeExtraProperties. Not caused by the upgrade: in 3 reruns per version, 3.46.0.6 failed once and 3.46.0.11 never; plain spark-shell on local-cluster also hits it on 3.46.0.6 (executor reads raw streamed file bytes as a frame header). Environment flake, tracked separately.