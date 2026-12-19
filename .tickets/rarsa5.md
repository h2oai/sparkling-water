---
id: rarsa5
status: open
type: task
effort: normal
blocked-by: [yurra7]
created: 2026-12-16T04:33:44Z
---
# R.4c Release-candidate tests: PySparkling, integTest, external backend

Step R.4c. Nothing runs CI on `mm/refactoring`, and the PySparkling Python tests have not run since the release-track changes (locally blocked by `yurra7`). Run on the release candidate (local after `yurra7`, or in the Linux build image):
- `:sparkling-water-py:testPython`, `:sparkling-water-py-scoring:testPython` (includes the generated GLM params from H2O 3.46.0.11);
- `integTest` (internal backend, local-cluster);
- external backend smoke test with the 3.46.0.11 extended jar;
- `ci/databricksTests/run_local.sh` with the local scoring jar and package (passed on 2026-12-15).

Verify: results recorded with failures compared to `design/baseline-2026-11.md`; regressions get tickets before R.4e.