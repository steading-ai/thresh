output "network" {
  description = "Where the EC2 backend launches environments: the VPC, a subnet per availability zone, and the egress-only security group."
  value = {
    vpc_id            = aws_vpc.this.id
    subnet_ids        = [for zone in local.zones : aws_subnet.public[zone].id]
    security_group_id = aws_security_group.environment.id
  }
}
