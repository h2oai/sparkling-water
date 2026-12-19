---
id: lomde5
status: open
type: chore
effort: normal
created: 2026-12-19T01:38:09Z
---
# Benchmarks EMR Terraform: provider 6.x, no static keys, no public bucket

`benchmarks/src/main/terraform/aws` is broken today and was left out of R.4a1 (`vogat7`):
- `emr_benchmarks_deployment` pins AWS provider `2.68` inside the provider block (no arm64 builds, removed syntax); the build copies `emr_security` from `templates`, which now requires `~> 6.0`, so `terraform init` cannot satisfy both.
- It creates a `public-read` bucket plus a public bucket policy; new buckets reject ACLs by default.
- `set_automatic_shutdown.sh` writes `aws_access_key`/`aws_secret_key` into an S3 object. Use the EC2 instance role (grant `elasticmapreduce:TerminateJobFlows` on the cluster) or EMR auto-termination (`auto_termination_policy`) instead.
- Same template changes as `vogat7`: `versions.tf`, optional credentials with session token, `default_tags`, gp3 `ebs_config`, `aws_s3_object`.

Low priority: benchmarks are internal and not part of the release. Verify with `terraform validate` on `benchmarks/build/terraform/aws`.