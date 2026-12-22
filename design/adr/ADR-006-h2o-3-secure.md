# ADR-006: H2O-3 Secure 3.48 for Sparkling Water releases

- Status: proposed (first draft 2026-12-14, revised 2026-12-22)
- Date: 2026-12-22
- Context documents: [ADR-001](ADR-001-h2o-line-and-jdk21.md) (decisions 1, 2 and 5), `design/RENOVATION_PLAN.md`
  (Release track R.5–R.7, step 5.12), ticket notes on `kamyu6` (licensing, artifacts) and `isomu1` (trial results)

## Context

- Open-source H2O-3 ends at 3.46 for Sparkling Water. 3.46.0.12 blocks MOJO export without Secure, so the last
  open-source pin is 3.46.0.11 (R.2). Newer H2O-3 is H2O-3 Secure, which requires a licence from 3.48 on.
- Two different builds are published as 3.48.0.1, with the same version and the same signing key (#5810):

  | Build | Licence check | Published as |
  |---|---|---|
  | September release | no | Maven repository, Python wheel, R package, `h2o.jar`, Hadoop drivers on the download page |
  | Licensed build | yes | `h2o` on PyPI since 2026-11-27, a second Maven repository (`maven-lic`) since 2026-12-18 |

- The H2O-3 team calls the `maven-lic` repository a stop-gap: it was built locally, with no CI run on the Maven
  artifacts. No licensed Hadoop driver, R package or Kubernetes image of 3.48.0.1 is published.
- The H2O-3 team plans 3.48.0.2 for January 2027 as the reviewed licensed release, under one version number. On
  2026-12-22 it is not released and has no fixed date.
- `water.JavaVersionSupport` accepts Java 8–17 in both builds of 3.48.0.1. On the H2O-3 branch for 3.48.0.2 it accepts
  Java 8–21. Jetty 9 is the default web server in both.
- The trial (`isomu1`, 2026-12-14) ran the licensed build, compiled from source, on Linux x86-64 with JDK 11 and Spark
  3.5.10. The Scala suites gave the same results as on 3.46.0.11 and PySparkling passed. On Kubernetes with three
  executor pods, GBM, GLM and XGBoost trained and scored. The published `maven-lic` artifacts have been tested on macOS
  only (#5810).
- The licence check has two parts. `hex.genmodel.license.LicenseManager` in `h2o-genmodel` runs on every MOJO or POJO
  load. `water.license.LicenseExtension` in the `h2o-license` module runs at node start, if that module is on the
  classpath.
- The licence is looked up in this order: `H2O_LICENSE_KEY`, `-license_file` / `h2o.license.file`,
  `H2O_LICENSE_FILE`, `/license/license.sig`, `~/.h2oai/license.sig`.
- PySparkling and the `sparkling-water-package` and `sparkling-water-scoring-package` jars contain the H2O-3 classes, so
  publishing them publishes H2O-3 Secure binaries. The single modules on Maven Central (`core`, `ml`, `scoring`) do not:
  their POMs name `ai.h2o:h2o-*` as dependencies. No 3.48 module of H2O-3 is on Maven Central.

## Decision (proposed)

1. **From R.6 on, `mm/refactoring` depends on H2O-3 Secure.** The H2O-3 version stays a single build property
   (`h2oMajorVersion`, `h2oBuild`). This supersedes ADR-001 decision 1 (M1–M3 on open-source 3.46.0.6) and decision 5
   (Secure adopted later, in step 5.12). The 3.46.0.11-1 release (R.4) is the last one on open-source H2O-3.
2. **The first Sparkling Water release on Secure builds on 3.48.0.2.** R.7 becomes 3.48.0.2-1. No release is built on
   3.48.0.1: the September build has no licence check, and the licensed build has no reviewed Maven artifacts and no
   licensed driver, R package or image.
3. **Until 3.48.0.2 is out, development and tests use the licensed 3.48.0.1.** R.6 pins it, so that moving to 3.48.0.2
   is a change of version, location and checksums.
4. **H2O-3 comes from the H2O-3 release location on public S3, committed in `gradle.properties`.** There are no
   credentials and no command-line override. Only that repository may serve `ai.h2o:h2o-*` at the pinned version. The
   build verifies checksums of the H2O-3 artifacts, because neither the version nor the signature tells the two builds
   of 3.48.0.1 apart.
5. **Sparkling Water adds no licence handling and does not bundle `h2o-license`.** It does not read, forward or store
   a licence. Users supply it through H2O-3's own lookup on the driver and on every executor: the driver needs it to
   finish a `fit`, because the model comes back as a MOJO, and the executors need it to score. The documentation states
   this for each deployment type and recommends a file (for example a Kubernetes secret mounted at `/license`), because
   Sparkling Water logs the Spark configuration. Without `h2o-license` a missing licence fails with a clear
   `LicenseException`, but only at the end of the first `fit`. With it the failure comes at start-up, but on a cluster
   it shows as a closed connection, with the reason only in the executor log (measured in #5810).
6. **Releases go to the channels Sparkling Water uses today** (Maven Central, PyPI, Conda, S3, Docker Hub, GitHub),
   because the H2O-3 they contain enforces the licence the same way the public `h2o` package does. For the
   single modules on Maven Central, either 3.48.0.2 is on Maven Central too, or the documentation tells users to add
   the H2O-3 repository. *The H2O-3 Secure owners choose; see open question 2.*
7. **The Python wheel, R package, Hadoop driver and Kubernetes base image come from the same H2O-3 release as the
   jars.** The wheel is pinned by SHA-256. The external backend and RSparkling are not released on Secure until
   licensed versions of their parts exist.
8. **Java support follows the H2O-3 release.** If 3.48.0.2 ships with Java 21 accepted, Sparkling Water no longer needs
   to pass `-allow_unsupported_java`: ADR-001 decision 2 is dropped, step 4.5 keeps only its tests, and step 5.12 is
   removed. Until that is checked on the released build, ADR-001 decision 2 stays.
9. **Verification:** R.6 as written (the R.2 suites on the Secure build and the Databricks training suite on DBR
   16.4 LTS), run on Linux x86-64 in CI with a licence, and repeated on 3.48.0.2 before R.7. One extra run without a
   licence checks that the error is `LicenseException` and names the fix.

## Alternatives considered

- **Release on the licensed 3.48.0.1 now.** Earlier, but it ships H2O-3 artifacts that had no CI run or review, needs a
  second release weeks later, and leaves the external backend and R without a licensed build.
- **Release on the September 3.48.0.1.** It distributes H2O-3 Secure without a licence check.
- **Publish 3.48.0.1 to Maven Central.** Maven Central does not allow a version to be replaced or removed, and two
  different builds already share this one.

## Open questions

1. *Maintainers:* if 3.48.0.2 slips, does Sparkling Water wait? Proposed: wait, and amend this ADR if a release is
   needed earlier.
2. *H2O-3 Secure owners:* will 3.48.0.2 be on Maven Central, or do users add the H2O-3 repository?
3. *H2O-3 Secure owners:* is it acceptable that the node-start check does not run inside Sparkling Water (decision 5)?
4. *H2O-3 Secure owners:* does 3.48.0.2 include a licensed Hadoop driver, R package and Kubernetes image, and is Java
   21 supported in it?

## Consequences

- Every Sparkling Water user on 3.48 needs an H2O-3 Secure licence on every Spark JVM. A missing licence does not stop
  start-up; it fails the first model load with a message that names the environment variables and the file path.
- The first release on Secure depends on the H2O-3 release date.
- Anyone can build Sparkling Water on 3.48, because the repository is public. Running the training and scoring tests
  needs a licence, and CI needs one as a secret.
- Users who stay on open-source H2O-3 keep the 3.46.0.11-1 artifacts.
