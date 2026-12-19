# The data plane: what docs/data-model.md, ADR 0003 and ADR 0008 describe and
# internal/infra/defs declares, with defs' names renamed under var.name.

locals {
  # rename maps a name in defs to this deployment's.
  # The table and the store bucket share a name.
  rename = { for n in distinct(concat(
    [var.defs.table.name],
    [for b in var.defs.buckets : b.name],
    [for q in var.defs.queues : q.name],
    [for k in var.defs.keys : k.name],
  )) : n => "${var.name}${trimprefix(n, "thresh")}" }

  buckets = { for b in var.defs.buckets : b.name => b }
  keys    = { for k in var.defs.keys : k.name => k }
  queues  = { for q in var.defs.queues : q.name => q }

  # Every attribute the table or an index keys on. All are strings, as the
  # local stack creates them (internal/adapters/provision).
  key_attributes = toset(concat(
    [var.defs.table.partition_key, var.defs.table.sort_key],
    flatten([for i in var.defs.table.indexes : [i.partition_key, i.sort_key]]),
  ))
}

resource "aws_dynamodb_table" "this" {
  name                        = local.rename[var.defs.table.name]
  billing_mode                = "PAY_PER_REQUEST"
  hash_key                    = var.defs.table.partition_key
  range_key                   = var.defs.table.sort_key
  stream_enabled              = true
  stream_view_type            = var.defs.table.stream_view
  deletion_protection_enabled = var.deletion_protection

  dynamic "attribute" {
    for_each = local.key_attributes
    content {
      name = attribute.value
      type = "S"
    }
  }

  dynamic "global_secondary_index" {
    for_each = var.defs.table.indexes
    content {
      name            = global_secondary_index.value.name
      projection_type = "ALL"

      key_schema {
        attribute_name = global_secondary_index.value.partition_key
        key_type       = "HASH"
      }
      key_schema {
        attribute_name = global_secondary_index.value.sort_key
        key_type       = "RANGE"
      }
    }
  }

  ttl {
    attribute_name = var.defs.table.ttl_attribute
    enabled        = true
  }

  point_in_time_recovery {
    enabled = true
  }

  tags = var.tags
}

resource "aws_s3_bucket" "this" {
  for_each = local.buckets

  bucket = local.rename[each.key]
  tags   = var.tags
}

resource "aws_s3_bucket_public_access_block" "this" {
  for_each = local.buckets

  bucket                  = aws_s3_bucket.this[each.key].id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_ownership_controls" "this" {
  for_each = local.buckets

  bucket = aws_s3_bucket.this[each.key].id
  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "this" {
  for_each = local.buckets

  bucket = aws_s3_bucket.this[each.key].id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "this" {
  for_each = local.buckets

  bucket = aws_s3_bucket.this[each.key].id

  # defs' abort_uploads_after_days of 0 means no rule.
  dynamic "rule" {
    for_each = each.value.abort_uploads_after_days > 0 ? [each.value] : []
    content {
      id     = "abort-incomplete-multipart-uploads"
      status = "Enabled"
      filter {}
      abort_incomplete_multipart_upload {
        days_after_initiation = rule.value.abort_uploads_after_days
      }
    }
  }

  dynamic "rule" {
    for_each = each.value.expiry
    content {
      id     = rule.value.id
      status = "Enabled"

      dynamic "filter" {
        for_each = try(rule.value.tag_key, null) == null ? [] : [rule.value]
        content {
          tag {
            key   = filter.value.tag_key
            value = filter.value.tag_value
          }
        }
      }
      dynamic "filter" {
        for_each = try(rule.value.tag_key, null) == null ? [rule.value] : []
        content {
          prefix = try(rule.value.prefix, null)
        }
      }

      # A rule that names a setting takes its days from the deployment's
      # value of it, when the deployment gives one.
      expiration {
        days = lookup(var.expiry_days, try(rule.value.setting, ""), rule.value.days)
      }
    }
  }
}

resource "aws_sqs_queue" "this" {
  for_each = local.queues

  name                       = local.rename[each.key]
  fifo_queue                 = each.value.fifo
  visibility_timeout_seconds = each.value.visibility_timeout_seconds
  sqs_managed_sse_enabled    = true
  # High throughput for FIFO queues (ADR 0003): deduplication and the
  # throughput limit are per message group.
  deduplication_scope   = each.value.high_throughput ? "messageGroup" : null
  fifo_throughput_limit = each.value.high_throughput ? "perMessageGroupId" : null

  tags = var.tags
}

# A queue's dead-letter queue is set apart from the queue, since both are
# instances of the one resource above.
resource "aws_sqs_queue_redrive_policy" "this" {
  for_each = { for n, q in local.queues : n => q if try(q.dead_letter, null) != null }

  queue_url = aws_sqs_queue.this[each.key].id
  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.this[each.value.dead_letter].arn
    maxReceiveCount     = each.value.max_receives
  })
}

# The asymmetric key every token is signed with (docs/security.md, "Keys").
resource "aws_kms_key" "signing" {
  description              = "Signs ${var.name}'s tokens (ES256)."
  customer_master_key_spec = "ECC_NIST_P256"
  key_usage                = "SIGN_VERIFY"
  deletion_window_in_days  = 30
  tags                     = var.tags
}

resource "aws_kms_alias" "signing" {
  name          = "alias/${var.name}-signing"
  target_key_id = aws_kms_key.signing.key_id
}

# The symmetric keys defs declares, such as the HMAC key the API derives its
# idempotency request-hash key from (docs/security.md, "Secrets"). None
# rotates automatically: the API's derived key is a function of the key's
# material, so new material would refuse every live receipt as key_reused;
# a rotation is a new key, as "Secrets" describes.
resource "aws_kms_key" "this" {
  for_each = local.keys

  description              = "${local.rename[each.key]}, as internal/infra/defs declares it."
  customer_master_key_spec = each.value.spec
  key_usage                = each.value.usage
  deletion_window_in_days  = 30
  tags                     = var.tags
}

resource "aws_kms_alias" "this" {
  for_each = local.keys

  name          = "alias/${local.rename[each.key]}"
  target_key_id = aws_kms_key.this[each.key].key_id
}

# Deadlines are one-time schedules that send to the timers queue
# (internal/adapters/timers), assuming this role.
resource "aws_scheduler_schedule_group" "this" {
  name = var.name
  tags = var.tags
}

data "aws_caller_identity" "current" {}

resource "aws_iam_role" "scheduler" {
  name = "${var.name}-timers-scheduler"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "scheduler.amazonaws.com" }
      Action    = "sts:AssumeRole"
      Condition = { StringEquals = { "aws:SourceAccount" = data.aws_caller_identity.current.account_id } }
    }]
  })
  tags = var.tags
}

resource "aws_iam_role_policy" "scheduler" {
  name = "send-to-timers"
  role = aws_iam_role.scheduler.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = "sqs:SendMessage"
      Resource = aws_sqs_queue.this["thresh-timers"].arn
    }]
  })
}
