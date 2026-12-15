# ADR-006: H2O-3 Secure 3.48.0.1 for Sparkling Water releases

- Status: draft (proposed 2026-12-14; decisions 2, 3, 5 and 6 need the H2O-3 Secure owners)
- Date: 2026-12-14
- Context documents: [ADR-001](ADR-001-h2o-line-and-jdk21.md) (decisions 1, 2 and 5), `design/RENOVATION_PLAN.md`
  (Release track R.5–R.7, step 5.12), ticket notes on `kamyu6` (licensing, artifacts) and `isomu1` (trial results)

## Context

- Open-source H2O-3 ends at 3.46 for Sparkling Water. 3.46.0.12 blocks MOJO export without Secure, so the last
  open-source pin is 3.46.0.11 (R.2). Newer H2O-3 is H2O-3 Secure, and 3.48.0.1 is its current release.
- A trial (R.6 note, draft PR #5797) built `mm/refactoring` against Secure 3.48.0.1 with a four-file change. On Linux
  x86-64, JDK 11 and Spark 3.5.10 the Scala suites give the same results as on 3.46.0.11 and PySparkling passes. On
  Kubernetes with three executor pods, GBM, GLM and XGBoost train and score.
- There are two builds of 3.48.0.1: the September release, and that source plus a licence check (the build the public
  `h2o` Python package has shipped since 2026-11-27). They differ only in licensing. Only the September build has
  published Maven artifacts and a wheel; the trial built the licence build from source.
- The licence check has two parts. `hex.genmodel.license.LicenseManager` in `h2o-genmodel` runs on every MOJO or POJO
  load. `water.license.LicenseExtension` in the `h2o-license` module runs at node start. `h2o-license` is bundled only
  in the H2O assemblies and is not a Maven module.
- The licence is looked up in this order: `H2O_LICENSE_KEY`, `-license_file` / `h2o.license.file`,
  `H2O_LICENSE_FILE`, `/license/license.sig`, `~/.h2oai/license.sig`.
- Sparkling Water's assembly jars and the PySparkling package contain the H2O-3 classes. Publishing Sparkling Water
  therefore publishes H2O-3 Secure binaries.
- None of the 3.48.0.1 modules is on Maven Central. All 20 H2O-3 modules Sparkling Water depends on exist in 3.48.0.1,
  `h2o-jetty-9` included.
- `water.JavaVersionSupport` in the licence build accepts Java 8–17, the same range as 3.46. Its default web server
  is Jetty 9. The later 3.48.0.1-N rebuilds default to Jetty 12, which needs Java 17.

## Decision (proposed)

1. **From R.6 on, `mm/refactoring` depends on H2O-3 Secure 3.48.0.1.** The H2O-3 version stays a single build property
   (`h2oMajorVersion`, `h2oBuild`). This supersedes ADR-001 decision 1 (M1–M3 on open-source 3.46.0.6) and decision 5
   (Secure adopted later, in step 5.12). The 3.46.0.11-1 release (R.4) is the last one on open-source H2O-3.
2. **Sparkling Water releases build on the licence build of 3.48.0.1.** A release on the September build would
   distribute H2O-3 Secure without any licence check. *Needs confirmation from the H2O-3 Secure owners.*
3. **Coordinates stay `ai.h2o:<module>:3.48.0.1`; the repository is a private Maven repository run by the H2O-3
   team.** The build reads its URL and credentials from Gradle properties or the environment (`-Ph2oRepository` in
   the trial); nothing is committed. CI takes them from its credential store. *Open: the repository does not exist
   yet. Until it does, the licence build is built from source into a local directory.*
4. **Sparkling Water adds no licence handling.** It does not read, forward or store a licence. Users supply it
   through H2O-3's own lookup on the driver and on every executor: the driver needs it to finish a `fit`, because the
   model comes back as a MOJO, and the executors need it to score. The documentation states this for each deployment
   type (environment variable, or a file at one of the default paths, for example a Kubernetes secret mounted at
   `/license`).
5. **Publish channels follow decision 2.** With the licence build, Sparkling Water goes to the channels it uses today
   (Maven Central, PyPI, Conda, S3, Docker Hub, GitHub), because the H2O-3 it contains enforces the licence the same
   way the public `h2o` package does. Without it, releases stay on a private channel. *Needs a decision from the
   H2O-3 Secure product owner.*
6. **Python and R clients come from the same 3.48.0.1 release as the jars.** The Python wheel is
   `h2o-3.48.0.1-py3-none-any.whl` (py3-only, new release location). *Open: the location to pin, and the R package
   source, which the trial did not cover.*
7. **Supported Java stays 8–17; ADR-001 decision 2 still applies.** Secure 3.48.0.1 does not accept Java 21, so the
   `-allow_unsupported_java` path for Java 21 is still needed, and step 5.12 keeps only the question of dropping it
   once a Secure release certifies Java 21. Sparkling Water keeps `h2o-jetty-9`.
8. **Verification:** R.6 as written (the R.2 suites on the Secure build and the Databricks training suite on DBR
   16.4 LTS), plus one run with no licence that checks the error is `LicenseException` and names the fix.

## Open questions

- Is it acceptable that the node-start check does not run inside Sparkling Water? Today H2O nodes start and train
  without a licence, and the first failure is the MOJO load at the end of `fit`. Closing this needs `h2o-license` as a
  Maven module, or an early check in `H2OContext.getOrCreate`.
- Does the generated API expose the new GLM output `cross_validation_metrics_unrestricted_model`
  (`ModelMetricsBaseV3`), or keep ignoring it as the trial does?
- Is Jetty 9 on Java 11 still supported for embedders in later 3.48 builds?

## Consequences

- Every Sparkling Water user on 3.48 needs an H2O-3 Secure licence on every Spark JVM. A missing licence does not stop
  start-up; it fails the first model load with a message that names the environment variables and the file path.
- The build can no longer be reproduced from Maven Central alone. Contributors without access to the Secure
  repository can build and test only the 3.46.0.11 line.
- Users who stay on open-source H2O-3 keep the 3.46.0.11-1 artifacts.
- The R.7 release cannot be cut until decisions 2, 3 and 5 are confirmed.
