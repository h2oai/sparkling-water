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
variable "aws_region" {
  default = "us-east-1"
}
variable "aws_subnet_is_private" {
  description = "true for a subnet without an internet gateway; EMR then needs a service access security group"
  type = bool
  default = false
}
