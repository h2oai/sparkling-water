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