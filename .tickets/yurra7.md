---
id: yurra7
status: closed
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

## Note 2026-12-17T02:44:35Z

Fixed in gradle/python.gradle: createPythonEnv runs '<python> -m venv --clear <envPath>' before checkPython when the env has no interpreter; the plugin (2.3.0) then reuses it. Reproduced 'Python not found' on .gradle/python/3.11.18/3.5.0, then fixed: checkPython + pipInstall pass, rerun skips createPythonEnv. On this Mac the Spark tests also need SPARK_LOCAL_IP=127.0.0.1 (dirca5). Results 2026-12-16, JDK 11, Python 3.11.18: py-scoring testPythonMojoPipeline 7/7, testPython 19/20; py testPythonMojoPipeline 7/7, testPython 253 passed, 5 failed, 1 skipped. Failures: 4 XGBoost (no native XGBoost on macOS arm64, baseline) and testMojoPredictions (1 ULP, ticket mered6). Plugin 4.x (useVenv) would also fix it but is a breaking upgrade; not done.