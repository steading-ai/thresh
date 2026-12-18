# The identity an EC2 environment boots with: the bootstrap identity of
# docs/adr/0004 (thresh#111). It reads one acquisition token, the
# parameter the reactor tagged with this instance's ARN, and nothing else;
# a job's other AWS access is workload identity through the edge. The
# tokens are SecureStrings under the account's aws/ssm key, which SSM
# decrypts for a caller allowed to read the parameter.

data "aws_caller_identity" "current" {}
data "aws_partition" "current" {}
data "aws_region" "current" {}

resource "aws_iam_role" "environment" {
  name = "${var.name}-environment"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "ec2.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
  tags = var.tags
}

resource "aws_iam_role_policy" "environment" {
  name = "own-acquisition-token"
  role = aws_iam_role.environment.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid      = "OwnAcquisitionToken"
      Effect   = "Allow"
      Action   = "ssm:GetParameter"
      Resource = "arn:${data.aws_partition.current.partition}:ssm:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:parameter/thresh/env/*"
      Condition = {
        StringEquals = { "ssm:resourceTag/thresh:instance-arn" = "$${ec2:SourceInstanceARN}" }
      }
    }]
  })
}

resource "aws_iam_instance_profile" "environment" {
  name = "${var.name}-environment"
  role = aws_iam_role.environment.name
  tags = var.tags
}
