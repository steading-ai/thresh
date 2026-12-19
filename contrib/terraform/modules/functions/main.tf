# The functions, their roles and log groups, and the event-source mappings
# that invoke them (docs/adr/0009-packaging-and-deployment.md).

locals {
  functions = { for f in var.defs.functions : f.name => f }
}

resource "aws_iam_role" "function" {
  for_each = local.functions

  name = "${var.name}-${each.key}"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "lambda.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
  tags = var.tags
}

resource "aws_iam_role_policy" "function" {
  for_each = local.functions

  name   = "${var.name}-${each.key}"
  role   = aws_iam_role.function[each.key].id
  policy = var.policies[each.key]
}

# Created before the function, so Lambda never creates it without a
# retention period.
resource "aws_cloudwatch_log_group" "function" {
  for_each = local.functions

  name              = "/aws/lambda/${var.name}-${each.key}"
  retention_in_days = var.log_retention_days
  tags              = var.tags
}

resource "aws_lambda_function" "this" {
  for_each = local.functions

  function_name = "${var.name}-${each.key}"
  role          = aws_iam_role.function[each.key].arn
  runtime       = "provided.al2023"
  architectures = ["arm64"]
  handler       = "bootstrap"
  memory_size   = each.value.memory_mb
  timeout       = each.value.timeout_seconds
  filename      = "${var.package_dir}/${each.key}.zip"
  # Lambda's own hash of the package, which the provider compares with
  # what Lambda reports (ADR 0009, "Reproducible builds").
  code_sha256 = filebase64sha256("${var.package_dir}/${each.key}.zip")

  # -1 reserves nothing: https://registry.terraform.io/providers/hashicorp/aws/6.75.0/docs/resources/lambda_function#reserved_concurrent_executions-1
  reserved_concurrent_executions = lookup(var.reserved_concurrency, each.key, -1)

  logging_config {
    log_format = "JSON"
    log_group  = aws_cloudwatch_log_group.function[each.key].name
  }

  environment {
    variables = var.environment[each.key]
  }

  tags = var.tags

  depends_on = [aws_iam_role_policy.function]

  lifecycle {
    precondition {
      condition     = alltrue([for f in keys(var.reserved_concurrency) : contains(keys(local.functions), f)])
      error_message = "reserved_concurrency names a function defs.json doesn't declare."
    }
  }
}

resource "aws_lambda_event_source_mapping" "queue" {
  for_each = { for m in var.defs.queue_mappings : m.queue => m }

  function_name           = aws_lambda_function.this[each.value.function].arn
  event_source_arn        = var.queues[each.key].arn
  batch_size              = each.value.batch_size
  function_response_types = each.value.report_batch_item_failures ? ["ReportBatchItemFailures"] : []

  # 0 leaves the mapping uncapped.
  dynamic "scaling_config" {
    for_each = each.value.maximum_concurrency > 0 ? [each.value.maximum_concurrency] : []
    content {
      maximum_concurrency = scaling_config.value
    }
  }

  tags = var.tags
}

resource "aws_lambda_event_source_mapping" "stream" {
  for_each = { for m in var.defs.stream_mappings : m.function => m }

  function_name                      = aws_lambda_function.this[each.key].arn
  event_source_arn                   = var.table.stream_arn
  starting_position                  = each.value.starting_position
  batch_size                         = each.value.batch_size
  maximum_batching_window_in_seconds = each.value.maximum_batching_window_in_seconds
  parallelization_factor             = each.value.parallelization_factor
  maximum_retry_attempts             = each.value.maximum_retry_attempts
  maximum_record_age_in_seconds      = each.value.maximum_record_age_in_seconds
  bisect_batch_on_function_error     = each.value.bisect_batch_on_function_error
  function_response_types            = each.value.report_batch_item_failures ? ["ReportBatchItemFailures"] : []

  # The filter the streams shim applies locally, from the same definition
  # (defs.ReactorStream), so the reactor sees the same events on AWS.
  filter_criteria {
    dynamic "filter" {
      for_each = each.value.filter_criteria
      content {
        pattern = filter.value
      }
    }
  }

  destination_config {
    on_failure {
      destination_arn = var.queues[each.value.on_failure].arn
    }
  }

  tags = var.tags
}
