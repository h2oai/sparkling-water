# Workflows

| Workflow | When it runs | What it does |
| --- | --- | --- |
| `ci.yml` | Pull requests, pushes to `master` and `rel-*`, weekly | Builds every Spark version and runs the tests. `CI passed` is the required check. |
| `kubernetes.yml` | Weekly, pull requests that change the images | Runs Scala, Python and R on Kubernetes in Minikube |
| `nightly.yml` | Daily | Runs the full tests against a published H2O build, then publishes a nightly build |
| `databricks.yml` | Weekly | Runs Scala, Python and R notebooks on Databricks |
| `benchmarks.yml` | Weekly | Runs the benchmarks on an EMR cluster in AWS |
| `release.yml` | By hand, on a `rel-3.*` branch | Builds and publishes a release |
| `_spark-tests.yml` | Called by `ci.yml` and `nightly.yml` | Tests one Spark version |

The nightly run uses the H2O build in `testH2OBranch` and `testH2OBuild` in `gradle.properties`. It stays on 3.46.0.11,
because later open source builds block MOJO export, which Sparkling Water needs for every model.

Scheduled workflows run on `master` only. A pull request that changes one of these workflows gets a dry run of it, which
publishes nothing.

## Release

1. On the `rel-3.*` branch, run **Release** with **Dry run** ticked. It builds, signs and checks everything.
2. Run it again without **Dry run**. A maintainer approves it when GitHub asks.
3. Publish the uploaded files at <https://central.sonatype.com/publishing>. Maven Central is the only target that needs
   this.

If a job fails halfway, re-run the failed jobs. Everything before Maven Central can be published twice without harm.

## Secrets and variables

They all go in the repository settings. A workflow whose secrets are missing skips the part that needs them and says so,
except for a release, which stops before it builds anything.

| Secret | Used for |
| --- | --- |
| `DRIVERLESS_AI_LICENSE_KEY` | MOJO pipeline tests |
| `RELEASE_GRADLE_PROPERTIES` | `signing.keyId` and `signing.password` of the release key, one on each line |
| `RELEASE_SECRET_KEY_RING` | The release key ring (`secring.gpg`), base64 |
| `CENTRAL_PORTAL_BEARER_TOKEN` | Maven Central. The base64 of `username:password` from a Central Portal user token. |
| `GH_OIDC_ROLE_SHARED_SERVICES_PROD` | ARN of the IAM role that can write to `s3://h2o-release/sparkling-water/` |
| `ANACONDA_USERNAME`, `ANACONDA_PASSWORD` | Anaconda |
| `DOCKERHUB_USERNAME`, `DOCKERHUB_PASSWORD` | Docker Hub |
| `DATABRICKS_HOST`, `DATABRICKS_TOKEN` | Databricks tests |
| `AWS_BENCHMARKS_ROLE` | ARN of the IAM role that creates the benchmark cluster. Sessions must be allowed to last 5 hours. |

| Variable | Used for |
| --- | --- |
| `BENCHMARKS_AWS_VPC`, `BENCHMARKS_AWS_SUBNET` | Network for the benchmark cluster, in `us-west-2` |
| `DATABRICKS_NODE_TYPE` | Optional. Databricks instance type, `m5.large` by default. |

PyPI needs no secret. Each `h2o-pysparkling-<spark>` and `h2o-pysparkling-scoring-<spark>` project on PyPI needs a
trusted publisher with the owner `h2oai`, the repository `sparkling-water`, the workflow `release.yml` and the
environment `release`. Add one before the first release for a new Spark version.

Both AWS roles are assumed through GitHub's OIDC provider, so no AWS keys are stored here.

The jobs that publish a release use the `release` environment. It only accepts `rel-3.*` branches, and someone in
`team-sparkling-water-maintainers` has to approve each run.
