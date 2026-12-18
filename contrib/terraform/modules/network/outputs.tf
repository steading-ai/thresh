output "network" {
  description = "Where and as what the EC2 backend launches environments: the VPC, a subnet per availability zone, the egress-only security group, and the bootstrap identity's instance profile and role."
  value = {
    vpc_id               = aws_vpc.this.id
    subnet_ids           = [for zone in local.zones : aws_subnet.public[zone].id]
    security_group_id    = aws_security_group.environment.id
    instance_profile_arn = aws_iam_instance_profile.environment.arn
    role_arn             = aws_iam_role.environment.arn
  }
}
