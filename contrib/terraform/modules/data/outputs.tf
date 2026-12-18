output "table" {
  description = "The table's name, ARN and stream ARN."
  value = {
    name       = aws_dynamodb_table.this.name
    arn        = aws_dynamodb_table.this.arn
    stream_arn = aws_dynamodb_table.this.stream_arn
  }
}

output "buckets" {
  description = "Each bucket's name and ARN, by its name in defs."
  value       = { for n, b in aws_s3_bucket.this : n => { name = b.bucket, arn = b.arn } }
}

output "queues" {
  description = "Each queue's name, URL and ARN, by its name in defs."
  value       = { for n, q in aws_sqs_queue.this : n => { name = q.name, url = q.url, arn = q.arn } }
}

output "signing_key" {
  description = "The KMS signing key's ID, ARN and alias."
  value = {
    id    = aws_kms_key.signing.key_id
    arn   = aws_kms_key.signing.arn
    alias = aws_kms_alias.signing.name
  }
}

output "keys" {
  description = "Each key defs declares, its ID, ARN and alias, by its name in defs."
  value = { for n, k in aws_kms_key.this : n => {
    id    = k.key_id
    arn   = k.arn
    alias = aws_kms_alias.this[n].name
  } }
}

output "parameter_prefixes" {
  description = "The SSM Parameter Store paths Thresh's code writes under: secrets (internal/domain/secret.Name) and acquisition tokens (internal/adapters/acquisition.Name). The code fixes them under /thresh/, whatever the deployment's name."
  value = {
    secrets = "/thresh/secrets/"
    env     = "/thresh/env/"
  }
}

output "scheduler" {
  description = "The schedule group, and the role its schedules assume to send to the timers queue, its ARN and name."
  value = {
    group     = aws_scheduler_schedule_group.this.name
    role_arn  = aws_iam_role.scheduler.arn
    role_name = aws_iam_role.scheduler.name
  }
}
