---
id: gimiy3
status: open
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