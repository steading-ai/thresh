# A queue that only fills when something failed for good: a dead-letter
# queue no function drains, or where the stream puts the batches it gave up
# on. A message in one waits for an operator (ADR 0003).
locals {
  drained = [for m in local.defs.queue_mappings : m.queue]
  failure_queues = toset(concat(
    [for q in local.defs.queues : q.dead_letter if lookup(q, "dead_letter", null) != null && !contains(local.drained, q.dead_letter)],
    [for m in local.defs.stream_mappings : m.on_failure],
  ))
}

resource "aws_cloudwatch_metric_alarm" "failure_queue" {
  for_each = local.failure_queues

  alarm_name          = "${module.data.queues[each.key].name}-not-empty"
  alarm_description   = "${module.data.queues[each.key].name} holds a message that failed for good; ADR 0003 says what each queue's messages cost and docs/deployment.md how to recover them."
  namespace           = "AWS/SQS"
  metric_name         = "ApproximateNumberOfMessagesVisible"
  dimensions          = { QueueName = module.data.queues[each.key].name }
  statistic           = "Maximum"
  period              = 300
  evaluation_periods  = 1
  comparison_operator = "GreaterThanThreshold"
  threshold           = 0
  # SQS stops publishing an empty, idle queue's metrics.
  treat_missing_data = "notBreaching"
  alarm_actions      = var.alarm_actions
  ok_actions         = var.alarm_actions
  tags               = local.tags
}
