##
## Output variables - used or created resources
##
output "master_public_dns" {
  value = aws_emr_cluster.sparkling-water-cluster.master_public_dns
}
output "bucket" {
  value = format("s3://%s", aws_s3_bucket.deployment_bucket.bucket)
}
output "benchmark_results" {
  value = format("s3://%s/results.tar.gz", aws_s3_bucket.deployment_bucket.bucket)
}
output "benchmark_finished_file" {
  value = format("s3://%s/finished", aws_s3_bucket.deployment_bucket.bucket)
}
