---
id: novup7
status: open
type: task
effort: normal
children:
  - gimiy3
  - vogat7
  - lomde5
  - hefot7
  - yurra7
  - mered6
  - puszo3
  - rarsa5
  - damiw9
  - tepik2
  - karoh2
  - adeli2
created: 2026-12-12T00:04:13Z
---
# R.4 Release 3.46.0.11-1 (Spark 3.5)

Step R.4 of design/RENOVATION_PLAN.md (Release track). Last Sparkling Water release on open-source H2O-3.

Flow (user decision 2026-12-15): prepare everything on `mm/refactoring`; once all of it is ready, merge
`mm/refactoring` into `master`, then `master` into the existing `rel-3.46`, and release from `rel-3.46` (the release
plugin's `requireBranch 'rel-3.*'` and `getS3Path()` both accept that branch name). No new release branch.

Children, in order: R.4a release prep (version, changelog, release-job fixes), R.4b Maven Central via the Central
Portal, 1.11c local PySparkling venv, R.4c release-candidate tests, R.4d CODEOWNERS, R.4e merges into `master` and
`rel-3.46`, R.4f Jenkins dry run, R.4g publish and verify.

Done = all children closed; then tk note + tk close.

## Note 2026-12-12T01:10:41Z

From R.2: S3 has no Hadoop driver zips for 3.46.0.12 (h2o-release/h2o/rel-3.46.0/12/h2o-3.46.0.12-<dist>.zip return 403 for cdh6.3, hdp3.1, cdp7.2, mapr6.1, iop4.2; all exist for 3.46.0.6), although buildinfo.json still lists 28 distributions. So external backend automatic mode on YARN (h2odriver via bin/get-h2o-driver.sh / downloadH2ODriverJar) has no drivers for this release; the standalone Rjar/h2o.jar, the release zip, the Python wheel and the R package exist. Changelog must state it, and the generated driver list (dist/build.gradle SUBST_H2O_DRIVERS_LIST, doc) should not advertise drivers that cannot be downloaded; Jenkins release stages that download drivers (sparklingWaterPipeline.groovy downloadH2ODriverJar) may fail.

## Note 2026-12-12T03:16:20Z

Superseded by the switch to 3.46.0.11 (user decision 2026-12-11): all 28 Hadoop driver zips listed in buildinfo.json exist for 3.46.0.11 (and 3.46.0.6), so the driver gap in the previous note does not apply. hdp3.1 is not an H2O distribution name (my probe was wrong).