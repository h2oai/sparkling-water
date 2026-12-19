---
id: vogat7
status: in_progress
type: bug
effort: easy
created: 2026-12-17T02:30:15Z
---
# R.4a1 EMR Terraform templates: pin the AWS provider, accept SSO session credentials

Found while trying to test PR #5803 on EMR 7.0.0 (`gimiy3` notes). Two bugs in `templates/src/terraform/aws` (and the copy in `benchmarks/src/main/terraform/aws`):

- The AWS provider is unpinned. Provider 6.x (6.75 today) rejects `enable_classiclink` / `enable_classiclink_dns_support` on `aws_vpc`, so `terraform plan` fails. Pin a provider version (`required_providers`) and drop the ClassicLink arguments.
- The provider blocks take only `access_key` / `secret_key`, so temporary SSO credentials fail with InvalidClientTokenId. Accept a session token, or leave credentials to the default chain (`AWS_PROFILE` / env vars) when the keys are not set.

Verify: `terraform init && terraform validate` and `terraform plan` with SSO credentials pass for both modules. A full `apply` needs an AWS account whose SCP lets `EMR_DefaultRole` call `ec2:RunInstances` (blocked in the H2O developer account by SCP `p-azt6kijp`, 2026-12-17).

## Note 2026-12-19T01:38:16Z

Template: versions.tf (terraform >= 1.3, aws ~> 6.0) in root and every module; ClassicLink args removed; provider credentials optional (null = default chain) + aws_session_token; aws_tags -> provider default_tags; gp3 ebs_config (2x32 GiB, EMR's default capacity for m5.xlarge) on master and core groups (DevOps requirement with the three h2o tags); aws_s3_object instead of aws_s3_bucket_object, bucket/object ACLs dropped (new buckets disable ACLs); unquoted depends_on; sw_package_url (https or s3) to test unreleased builds; modules/emr/variables.tf added to substituteTerraform (its SUBST_ defaults were never replaced). terraform validate passes for root, modules/emr, modules/network with provider 6.75.0. Benchmarks left out: ticket lomde5.