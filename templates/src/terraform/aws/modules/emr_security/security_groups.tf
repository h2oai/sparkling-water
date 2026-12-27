resource "aws_security_group" "master" {
  description = "Security group for master node"
  vpc_id = data.aws_vpc.main.id
  revoke_rules_on_delete = true
  ingress {
    from_port = 0
    to_port = 0
    protocol = "-1"
    cidr_blocks = [
      "0.0.0.0/0"]
  }

  egress {
    from_port = 0
    to_port = 0
    protocol = "-1"
    cidr_blocks = [
      "0.0.0.0/0"]
  }
  depends_on = [
    data.aws_subnet.main]
}

resource "aws_security_group" "slave" {
  description = "Security group for worker node"
  vpc_id = data.aws_vpc.main.id
  revoke_rules_on_delete = true
  ingress {
    from_port = 0
    to_port = 0
    protocol = "-1"
    cidr_blocks = [
      "0.0.0.0/0"]
  }

  egress {
    from_port = 0
    to_port = 0
    protocol = "-1"
    cidr_blocks = [
      "0.0.0.0/0"]
  }
  depends_on = [
    data.aws_subnet.main]
}

# EMR adds the rules it needs to this group; only used in private subnets
resource "aws_security_group" "service_access" {
  count = var.aws_subnet_is_private ? 1 : 0
  description = "EMR service access for a private subnet"
  vpc_id = data.aws_vpc.main.id
  revoke_rules_on_delete = true
}

# EMR's validation requires this rule up front; a separate rule resource keeps the rules EMR adds out of Terraform
resource "aws_vpc_security_group_ingress_rule" "service_access_from_master" {
  count = var.aws_subnet_is_private ? 1 : 0
  security_group_id = aws_security_group.service_access[0].id
  referenced_security_group_id = aws_security_group.master.id
  ip_protocol = "tcp"
  from_port = 9443
  to_port = 9443
  description = "EMR service access from the master node"
}
