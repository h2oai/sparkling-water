---
id: yurra7
status: open
type: bug
effort: easy
created: 2026-12-09T03:49:48Z
---
# 1.11c Local PySparkling tests: fix the virtualenv on Homebrew Python

`:sparkling-water-py-scoring:testPython` (and `py`) fail in `checkPython` on macOS with Homebrew Python 3.11
(`sysconfig` scheme `osx_framework_library`): the `ru.vyarus.use-python` plugin creates
`.gradle/python/<ver>/<spark>/` with `lib/` and `opt/homebrew/...` but no `bin/`, then reports "Python not found".
`python3.11 -m venv` builds a correct layout on the same machine; a venv interpreter as `-PpythonBinary` hits the same
error. Found while verifying 1.3a: the PySparkling MOJO pipeline tests could not be run locally. 1.12 needs these
tests runnable. Options: plugin upgrade / `python.virtualenvVersion`, `python.scope = USER` with a project-managed
venv, or `python.useVenv`. Verify: `./gradlew :sparkling-water-py-scoring:testPython -PpythonBinary=python3.11` runs
`test_mojo_pipeline.py` locally (licence present).