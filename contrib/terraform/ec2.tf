# What the EC2 backend (backend = "ec2") hears from EC2: an instance's
# state changes and Spot's two-minute interruption warnings, which an
# EventBridge rule delivers to the queue the reactor consumes
# (docs/adr/0002-execution-model.md, "EC2 Fleet backend").

resource "aws_cloudwatch_event_rule" "ec2" {
  count = var.backend == "ec2" ? 1 : 0

  name        = "${var.name}-ec2-events"
  description = "EC2 instance state changes and Spot interruption warnings, for the reactor."
  event_pattern = jsonencode({
    source = ["aws.ec2"]
    detail-type = [
      "EC2 Instance State-change Notification",
      "EC2 Spot Instance Interruption Warning",
    ]
  })
  tags = local.tags

  lifecycle {
    precondition {
      condition     = var.environment_network
      error_message = "backend = \"ec2\" launches into the environment network: set environment_network = true."
    }
  }
}

resource "aws_cloudwatch_event_target" "ec2" {
  count = var.backend == "ec2" ? 1 : 0

  rule = aws_cloudwatch_event_rule.ec2[0].name
  arn  = module.data.queues["thresh-ec2-events"].arn
}

resource "aws_sqs_queue_policy" "ec2_events" {
  count = var.backend == "ec2" ? 1 : 0

  queue_url = module.data.queues["thresh-ec2-events"].url
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid       = "EventBridge"
      Effect    = "Allow"
      Principal = { Service = "events.amazonaws.com" }
      Action    = "sqs:SendMessage"
      Resource  = module.data.queues["thresh-ec2-events"].arn
      Condition = { ArnEquals = { "aws:SourceArn" = aws_cloudwatch_event_rule.ec2[0].arn } }
    }]
  })
}
