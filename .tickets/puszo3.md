---
id: puszo3
status: in_progress
type: chore
effort: easy
created: 2026-12-22T17:54:30Z
---
# R.4b1 Pull request checks on GitHub Actions for mm/refactoring

PR #5805 (by Cindy Parker). Pull requests against `mm/refactoring` run no checks: the CI that replaced Jenkins (#5801) is only on `master`.

Cherry-pick #5801: the workflow files stay identical to `master`, plus the build and test fixes that still apply here. Quick checks run on every pull request; the `full-ci` label adds the external backend and all Python versions. Pushes to `mm/refactoring` do not start a run.

Out of scope: the release, nightly, Kubernetes and Databricks workflows (#5802), and whether the release job itself moves off Jenkins (`karoh2`).

Verify: a full run on the pull request, updated with `bilog3`, passes on both backends.