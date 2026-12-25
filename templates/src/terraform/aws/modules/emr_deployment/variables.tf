##
## Input Variables
##
variable "aws_access_key" {
  default = null
}
variable "aws_secret_key" {
  default = null
}
variable "aws_session_token" {
  default = null
}
variable "aws_tags" {
  type = map(string)
  default = {}
}
variable "aws_vpc_id" {}
variable "aws_subnet_id" {}

variable "aws_ssh_public_key" {
  default = ""
}
variable "aws_region" {
  default = "us-east-1"
}
variable "aws_emr_version" {
  default = "SUBST_EMR_VERSION"
}
variable "aws_core_instance_count" {
  default = "2"
}
variable "aws_instance_type" {
  default = "m5.xlarge"
}
variable "sw_version" {
  default = "SUBST_SW_VERSION"
}
variable "jupyter_name" {
  default = "admin"
}
variable "emr_managed_master_security_group_id" {}
variable "emr_managed_slave_security_group_id" {}
variable "emr_ec2_instance_profile_arn" {}
variable "emr_role_arn" {}
variable "sw_package_url" {
  description = "Sparkling Water zip (https:// or s3://); empty means the public release of sw_version"
  default = ""
}
variable "aws_s3_bucket_name" {
  description = "Existing S3 bucket for scripts and logs (under aws_s3_prefix); empty creates a new bucket"
  default = ""
}
variable "emr_service_access_security_group_id" {
  default = null
}
variable "aws_s3_bucket_region" {
  description = "Region of aws_s3_bucket_name; empty means aws_region"
  default = ""
}
variable "aws_s3_prefix" {
  description = "Key prefix in aws_s3_bucket_name; must be unique for each deployment that shares the bucket"
  default = "sparkling-water"
  validation {
    condition = trim(var.aws_s3_prefix, "/") != ""
    error_message = "The aws_s3_prefix value must not be empty."
  }
}
