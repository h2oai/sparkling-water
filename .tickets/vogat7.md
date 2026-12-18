---
id: vogat7
status: open
type: bug
effort: easy
created: 2026-12-17T02:30:15Z
---
# R.4a1 EMR Terraform templates: pin the AWS provider, accept SSO session credentials

Found while trying to test PR #5803 on EMR 7.0.0 (`gimiy3` notes). Two bugs in `templates/src/terraform/aws` (and the copy in `benchmarks/src/main/terraform/aws`):

- The AWS provider is unpinned. Provider 6.x (6.75 today) rejects `enable_classiclink` / `enable_classiclink_dns_support` on `aws_vpc`, so `terraform plan` fails. Pin a provider version (`required_providers`) and drop the ClassicLink arguments.
- The provider blocks take only `access_key` / `secret_key`, so temporary SSO credentials fail with InvalidClientTokenId. Accept a session token, or leave credentials to the default chain (`AWS_PROFILE` / env vars) when the keys are not set.

Verify: `terraform init && terraform validate` and `terraform plan` with SSO credentials pass for both modules. A full `apply` needs an AWS account whose SCP lets `EMR_DefaultRole` call `ec2:RunInstances` (blocked in the H2O developer account by an organisation SCP, 2026-12-17).