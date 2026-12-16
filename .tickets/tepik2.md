---
id: tepik2
status: open
type: chore
effort: normal
created: 2026-12-16T04:33:44Z
---
# R.4e Merge mm/refactoring into master, then master into rel-3.46

Step R.4e, done by the user once R.4a–R.4d are closed. `mm/refactoring` fast-forwards `master` (0 behind on 2026-12-15). Then merge `master` into the existing `rel-3.46` with a merge commit, keeping its release-plugin history (`rel-3.46` has 38 commits not on `master`, e.g. version commits and reverts). Expected conflicts: `gradle.properties` `version` (take `3.46.0.11-1-SNAPSHOT`), `doc/CHANGELOG.rst`.

Verify: `rel-3.46` builds; its tree equals `master` except release-plugin version lines; `git cherry` shows nothing of `rel-3.46` missing on `master`.