---
id: gimiy3
status: closed
type: chore
effort: normal
created: 2026-12-16T04:33:43Z
---
# R.4a Release prep on mm/refactoring: version, changelog, release-job fixes

Step R.4a of design/RENOVATION_PLAN.md. Everything the release job reads from the code, fixed on `mm/refactoring` so `master` and then `rel-3.46` inherit it.

- `gradle.properties` `version=3.46.0.11-1-SNAPSHOT` (today a stale `3.46.0.2-1-SNAPSHOT`; `rel-3.46` is at `3.46.0.7-1-SNAPSHOT`).
- `doc/CHANGELOG.rst` entry v3.46.0.11-1: Spark 3.5 download only; H2O-3 3.46.0.11 (new GLM `control_variables`, `remove_offset_effects`), MOJO2 2.9.3 (commons-* bumps), PySparkling without `pkg_resources`, JMH leak fix; Spark 2.3–3.4 dropped (ADR-002, users keep 3.46.0.6-1); last release on open-source H2O-3. Known issues: `sikis4`, `lusoj4`, `fudar1`, `kumaz1`, DataExchangeTestSuite (`garog9`).
- Port `d2077ccf8` from `rel-3.46` (removes failing apt repos in `ci/commons.groovy` `installDocker`).
- `gradle-spark3.5.properties` `supportedEmrVersion`: an EMR 7.x release with Spark 3.5 (6.10 ships Spark 3.3).
- `bin/build-kubernetes-images.sh:43` `java_image_tag=11-jre-slim-buster`: Spark 3.5's Dockerfile is `FROM eclipse-temurin:<tag>`; use a tag that exists (e.g. `17-jre-jammy`) or decide not to publish images.
- `ci/Jenkinsfile-release` conda build and twine use `sw_env_python3.6`; use a 3.9+ env. Check `pythonEnvironments` (3.6/3.7 still listed) against the Spark 3.5 floor.
- `ci/Jenkinsfile-release` `prepareReleaseNotes` is an empty TODO: drop it or note that notes are manual.

Verify: `./gradlew build -x check` and `dist` at the new version; `getS3Path()` returns "" on a branch named `rel-3.46`.

## Note 2026-12-16T21:08:09Z

Done on branch mm/chore/release-prep-3.46.0.11. Decisions: release job uses conda env sw_env_python3.11 (exists in CI image 84; pythonEnvironments left as-is because it describes that image and changing it needs an image rebuild + dockerImageVersion bump). openjdk:11-jre-slim-buster is 404 on Docker Hub and CI image rewrites Spark's Dockerfile to openjdk, so build-kubernetes-images.sh now builds the JVM image from a copy pinned to eclipse-temurin:11-jre-jammy (not built locally: no Docker). EMR default emr-7.0.0 (Spark 3.5.0, AWS release notes); EMR 7 defaults to Java 17, so templates add spark-defaults executorEnv/appMasterEnv JAVA_HOME per AWS docs; not run on EMR. updateChangeLog param + empty prepareReleaseNotes stage removed; changelog is manual. CHANGELOG entry says (unreleased): set the date at release (R.4g). s3path verified in a throwaway clone: '' on rel-3.46, 'mm-refactoring/' here.

## Note 2026-12-17T00:20:34Z

EMR test 2026-12-16 (the sandbox AWS account, DeveloperAccess): not run. Template: unpinned AWS provider (6.75) rejects enable_classiclink*; provider blocks take access/secret key only, so SSO temp creds fail. Apply blocked by org SCP (s3:CreateBucket) and session policy (ec2:CreateVpc). Manual create-cluster emr-7.0.0 in the existing VPC: VALIDATION_ERROR, an organisation SCP denies ec2:RunInstances for EMR_DefaultRole. Everything created was removed (IAM roles, instance profile, key pair, DHCP options, 3 EMR SGs, S3 uploads). EMR 7 + Java 8 settings remain unverified.

## Note 2026-12-17T00:32:21Z

EMR retry 2026-12-17 with DevOps tags (h2o/owner, h2o/environment=dev, h2o/scheduling=self-managed): tags reached RunInstances (instance, ENI, volume), still denied by the same organisation SCP for EMR_DefaultRole. Not a tagging issue; SCP content not readable with DeveloperAccess. Cleaned up again (3 SGs, 3 roles, instance profile, S3 prefix). Needs DevOps: what the SCP requires for EMR, or an exception.