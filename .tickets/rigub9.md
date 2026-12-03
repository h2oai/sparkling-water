---
id: rigub9
status: closed
type: bug
effort: easy
created: 2026-11-11T03:56:37Z
---
# R.3 Drop pkg_resources from the PySparkling initializer

Step R.3 of design/RENOVATION_PLAN.md (Release track; was 1.12a). Found by 0.2a.

`ai/h2o/sparkling/Initializer.py` (`isRunningViaDBCConnect`, used by `getVersion`) imports `pkg_resources`, which recent setuptools releases removed. Released 3.46.0.6 PySparkling and PySparkling scoring fail at import time in any environment with current setuptools (`ModuleNotFoundError: No module named 'pkg_resources'`); `ci/databricksTests/scoring/run_local.sh` pins `setuptools<80` as a workaround. Replace with `importlib.metadata` (Python 3.8+) in `py-scoring` (the only copy; `py` packages it too), add a unit test that imports the initializer without setuptools installed, then remove the pin from `run_local.sh`. Verify: `:sparkling-water-py-scoring:testPython`; `run_local.sh` green with the locally built scoring wheel and no setuptools pin.

Done = the Verify condition holds; then tk note + tk close.

## Note 2026-12-03T19:59:09Z

Done: `Initializer.py` no longer imports `pkg_resources`: the jar of an unpacked package is resolved from the package path, `isRunningViaDBCConnect` uses `importlib.metadata` (Python 3.8+, the Spark 3.5 floor; the Spark 3.4-and-older builds still list 3.6/3.7 until 1.4/1.5). New `py-scoring/tests/unit/simple/test_initializer_without_pkg_resources.py` (3 tests, block `pkg_resources` through `sys.modules`). Deviation: `run_local.sh` keeps the `setuptools<80` pin for the released 3.46.0.6 package, which still needs it, and drops it for a local `PY_PACKAGE`. Verified on macOS arm64, Python 3.11: `:sparkling-water-py-scoring:testPython` 15 passed, 1 failed (`testMojoPredictions`, fails the same way on `mm/refactoring` without this change: 1 row differs under exact comparison; needs its own ticket); `run_local.sh` with the local scoring jar and package in a venv without setuptools: scala PASSED, python PASSED (the same run with the old initializer fails with `No module named 'pkg_resources'`). Ticket file edited by hand: the `tk` CLI is not installed on this machine.