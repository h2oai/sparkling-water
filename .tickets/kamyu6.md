---
id: kamyu6
status: open
type: task
effort: normal
created: 2026-12-12T00:04:13Z
---
# R.5 ADR-006 H2O-3 Secure 3.48.0.1 for Sparkling Water releases

Step R.5 of design/RENOVATION_PLAN.md (Release track).

Moves H2O-3 Secure from step 5.12 (after M3) to now; supersedes ADR-001 decisions 1 and 5. Decide and record:
artifact coordinates and repository (3.48.x is not on Maven Central), build/CI credentials, licensing and the
channels Sparkling Water artifacts that depend on Secure may be published to (Maven Central, PyPI, Conda, S3, Docker
Hub), the Python client and R package sources, supported Java versions (does Secure certify 17 and 21; does ADR-001
decision 2 still apply), and what becomes of step 5.12. Update ADR-001's status and the plan accordingly.

Done = ADR-006 accepted; then tk note + tk close.

## Note 2026-12-14T18:56:55Z

2026-12-14: the Driverless AI licence does not unlock OSS H2O-3 3.46.0.12. EnterpriseGate.block() is called unconditionally from ModelsHandler.fetchMojo/exportMojo/fetchJavaCode; ModelMojoWriter/Model.toJava/mojo-pipeline writers use blockUnlessTestHarness (only H2O's water.runner.H2ORunner test class lifts it). No 3.46.0.12 jar reads a licence file or env var. With DRIVERLESS_AI_LICENSE_FILE set, ml H2OTargetEncoderBinomialTestSuite + H2OGLMTestSuite: 21 of 28 fail with 412. ADR-006 must state how H2O-3 Secure 3.48.0.1 is licensed/unlocked.

## Note 2026-12-15T00:08:57Z

2026-12-14 (Steve): inputs for ADR-006 from a trial build of Sparkling Water on H2O-3 Secure 3.48.0.1. This answers "how is it licensed/unlocked" for the build that carries the licence check.

Licence check. Two places: (a) `hex.genmodel.license.LicenseManager.checkLicense()` in `h2o-genmodel`, on every MOJO/POJO load; (b) `water.license.LicenseExtension` in the `h2o-license` module, at node start. `h2o-license` is bundled only in the H2O assemblies and is not a Maven module, so a Sparkling Water built from the Maven modules carries (a) only. Measured: without a licence the H2O nodes start and the cluster forms; the first MOJO load throws `hex.genmodel.license.LicenseException: No valid H2O license found`. That includes the end of every `fit`, because the model comes back as a MOJO.

How the licence is supplied (first one found wins): env `H2O_LICENSE_KEY`, `-license_file` / `h2o.license.file`, env `H2O_LICENSE_FILE`, `/license/license.sig`, `~/.h2oai/license.sig`. The driver and every executor need it (driver to finish training, executors to score). No Sparkling Water code or Spark setting is needed; a file at one of the default paths on each JVM is enough.

Which 3.48.0.1. There are two builds of the same version: the September release, and that source plus the licence commits (what `pip install h2o` has shipped since 2026-11-27). They differ only in licensing. Published Maven artifacts and the Python wheel exist for the first only; the second had to be built from source for the trial. ADR-006 has to pick one, and the choice decides whether a Sparkling Water release enforces the licence at all.

Artifacts. All 20 H2O-3 modules Sparkling Water depends on exist in 3.48.0.1, `h2o-jetty-9` included. None is on Maven Central. Hosting (Maven Central vs a private repository) is open with the H2O-3 team. The Python wheel is now `h2o-3.48.0.1-py3-none-any.whl` under a different release path, so `py/build.gradle` needs the new name and prefix.

Java. The licence build defaults to Jetty 9, and it builds and passes the Sparkling Water suites on JDK 11. The later 3.48.0.1-N rebuilds default to Jetty 12, which needs Java 17. Whether Jetty 9 on Java 11 stays supported for embedders is a question for the H2O-3 team.

Test results are in the note on isomu1.