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
