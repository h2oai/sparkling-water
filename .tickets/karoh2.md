---
id: karoh2
status: open
type: task
effort: normal
created: 2026-12-16T04:33:44Z
---
# R.4f Jenkins release dry run from rel-3.46

Step R.4f. Run `ci/Jenkinsfile-release` on `rel-3.46` with `releaseFor=3.5`, `wasH2OUpgraded=true` and every publish flag off (`publishTo*`, `buildConda`, `releaseOnGithub`). The job has not run since 2024-11: check that the build image `sparkling_water_tests:84` (`gradle.properties`, `ci/commons.groovy`) still exists and fits Python 3.9+ / JDK; that the `release` task's `requireBranch 'rel-3.*'` passes; that `getS3Path()` gives the top-level path. Decide whether Docker images (k8s, and the R image that ADR-003 dropped) are published.

Verify: dry run green; the produced dist zip, wheels and jars carry 3.46.0.11-1-3.5.