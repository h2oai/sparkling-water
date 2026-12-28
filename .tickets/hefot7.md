---
id: hefot7
status: open
type: chore
effort: normal
created: 2026-12-16T04:33:43Z
---
# R.4b Maven Central publishing via the Central Portal

Step R.4b. `gradle/publish/createStagingId.sh`, `uploadToNexus.sh`, `closeBucket.sh` call `https://oss.sonatype.org/service/local/staging/...`; OSSRH was shut down in 2025. Move to the Central Portal (OSSRH Staging API compatibility service `ossrh-staging-api.central.sonatype.com` with a Portal user token, or the Portal publisher API). The scripts ignore curl failures (`publishToNexus` in `build.gradle`, output to `out.txt`): fail the build on any non-2xx. `closeBucket.sh` only closes the staging repo; release is manual today. Remove the dead `oss.sonatype.org/content/repositories/releases` resolver from `build.gradle`.

Needs from the user: a Central Portal user token for the `ai.h2o` namespace, stored as the Jenkins credential the release job reads.

Verify: a dry upload of the 3.5 artifacts to a Portal deployment that is dropped, not published.

## Note 2026-12-28T06:09:35Z

2026-12-27: not started, waiting for a decision. Draft PR #5802 (against master) already replaces the Nexus scripts and ci/Jenkinsfile-release with GitHub Actions: publish_maven_central.sh uploads a USER_MANAGED bundle to the Portal publisher API and fails on HTTP errors or FAILED validation. Its secret is CENTRAL_PORTAL_BEARER_TOKEN (GitHub), not a Jenkins credential. Moving the Jenkins path to the Portal would duplicate it. Local check of the unsigned 3.46.0.11-1-3.5 repo (dist of 2026-12-16) against the Central rules: 11 components, 446 MB (limit 1 GB), POM elements, main/sources/javadoc jars and md5/sha1 all present; maven-metadata.xml must stay out of the bundle (#5802 excludes it). Not checked: signatures, a real upload. Still open: #5802 keeps the dead oss.sonatype.org resolver.