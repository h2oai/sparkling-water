---
id: vogat7
status: closed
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

## Note 2026-12-19T03:40:07Z

EMR run 2026-12-18 (account 017820685726, us-east-1, existing VPC private subnet, bucket test-emr-sparkling-water in us-west-2, tags h2o/owner, h2o/environment=dev, h2o/scheduling=self-managed, gp3 on both node groups per DevOps): SCP no longer blocks RunInstances. Fixed along the way: service access SG + 9443 rule for private subnets; per-object region for a bucket in another region; bootstrap 'pip install -U requests' fails on AL2023 (rpm); Jupyter step used /opt/conda/bin/jupyterhub (EMR 7: /opt/mamba/bin, hub DB in the hub's cwd /home/jovyan); PySparkling zip pattern also matched the scoring zip; swapped SG outputs; newline in notebook URL. Final clean 'terraform apply' of the committed template: 13 resources, cluster WAITING, Jupyter step OK, all EBS gp3 (6x32 GiB data, 3x15 GiB root), tags on cluster. Smoke (spark-submit with template's spark-defaults): Spark 3.5.0-amzn-0, driver Java 1.8.0_514, executors JAVA_HOME /usr/lib/jvm/java-1.8.0, H2OContext, GLM+GBM scored 500 rows, MOJO save/load 0 mismatches. terraform destroy: 13 destroyed; S3 prefixes removed; no EMR clusters, SGs, roles or key pairs left.

## Note 2026-12-25T20:46:40Z

Codex review of PR #5803, 2 P2 fixed: emr_service_access_security_group_id output depends on the 9443 ingress rule (cluster creation waits for it); aws_s3_prefix (default sparkling-water, unique per deployment sharing a bucket) replaces the fixed prefix. Checked with terraform validate, graph and plan of the prefix expression; EMR not rerun.