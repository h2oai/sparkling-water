---
id: kamyu6
status: open
type: task
effort: normal
created: 2026-12-12T00:04:13Z
---
# R.5 ADR-006 H2O-3 Secure 3.48.0.1 for Sparkling Water releases

Step R.5 of design/RENOVATION_PLAN.md (Release track).

Moves H2O-3 Secure from step 5.12 (after M3) to now; supersedes ADR-001 decisions 1 and 5. Decide and record:
artifact coordinates and repository (3.48.x is not on Maven Central), build/CI credentials, licensing and the
channels Sparkling Water artifacts that depend on Secure may be published to (Maven Central, PyPI, Conda, S3, Docker
Hub), the Python client and R package sources, supported Java versions (does Secure certify 17 and 21; does ADR-001
decision 2 still apply), and what becomes of step 5.12. Update ADR-001's status and the plan accordingly.

Done = ADR-006 accepted; then tk note + tk close.

## Note 2026-12-14T18:56:55Z

2026-12-14: the Driverless AI licence does not unlock OSS H2O-3 3.46.0.12. EnterpriseGate.block() is called unconditionally from ModelsHandler.fetchMojo/exportMojo/fetchJavaCode; ModelMojoWriter/Model.toJava/mojo-pipeline writers use blockUnlessTestHarness (only H2O's water.runner.H2ORunner test class lifts it). No 3.46.0.12 jar reads a licence file or env var. With DRIVERLESS_AI_LICENSE_FILE set, ml H2OTargetEncoderBinomialTestSuite + H2OGLMTestSuite: 21 of 28 fail with 412. ADR-006 must state how H2O-3 Secure 3.48.0.1 is licensed/unlocked.