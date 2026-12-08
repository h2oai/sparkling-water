---
id: cigoz7
status: open
type: task
effort: normal
created: 2026-12-08T00:03:02Z
---
# 2.4a DAI pipeline scoring in the Databricks runner

The 0.2 runner (`ci/databricksTests/scoring/`) scores only `binom_model_prostate.mojo`. Add an `H2OMOJOPipelineModel`
case to `test.scala` and `test.py`: load `mojo2data/pipeline.mojo` and the 1.3b fixtures, score, compare with expected,
save/reload. The licence reaches the cluster from a Databricks secret (secret scope as a runner parameter, exposed as
`DRIVERLESS_AI_LICENSE_KEY` via the cluster/job `spark_env_vars` `{{secrets/...}}` reference); never in logs, scripts
or commits. The runner fails (does not skip) when the licence is absent. M1a (2.5), M2a (3.6), M3a (4.2) and the CI
job (5.1) then cover DAI pipelines through the runner.

Verify: `run_local.sh` green with the licence and red without it; `run_databricks.sh --dry-run`, `shellcheck`;
one run on DBR 16.4 LTS with released 3.46.0.6 artifacts, recorded in `design/databricks-baseline-2026-11.md`.