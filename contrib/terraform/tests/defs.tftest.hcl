# Every table, bucket and queue defs.json declares has its resource in the
# module, as defs declares it. Run by mise run tf:check with a mocked
# provider, so it needs neither AWS nor credentials.

mock_provider "aws" {
  mock_data "aws_caller_identity" {
    defaults = {
      account_id = "123456789012"
    }
  }
}

variables {
  name = "deploy"
}

run "every_defs_resource" {
  command = apply

  assert {
    condition     = output.table.name == "deploy"
    error_message = "The table isn't defs.json's, renamed."
  }

  assert {
    condition     = sort(keys(output.buckets)) == sort([for b in jsondecode(file("defs.json")).buckets : b.name])
    error_message = "The buckets aren't defs.json's."
  }

  assert {
    condition     = alltrue([for n, b in output.buckets : b.name == "deploy${trimprefix(n, "thresh")}"])
    error_message = "A bucket isn't named under var.name."
  }

  assert {
    condition     = sort(keys(output.queues)) == sort([for q in jsondecode(file("defs.json")).queues : q.name])
    error_message = "The queues aren't defs.json's."
  }

  assert {
    condition     = alltrue([for n, q in output.queues : q.name == "deploy${trimprefix(n, "thresh")}"])
    error_message = "A queue isn't named under var.name."
  }
}

run "the_table_as_defs_declares_it" {
  command = apply

  module {
    source = "./modules/data"
  }

  variables {
    defs                = jsondecode(file("defs.json"))
    name                = "deploy"
    tags                = { "thresh:deployment" = "deploy" }
    deletion_protection = false
  }

  assert {
    condition = (
      sort([for i in aws_dynamodb_table.this.global_secondary_index : jsonencode([i.name, [for k in i.key_schema : [k.attribute_name, k.key_type]], i.projection_type])]) ==
      sort([for i in var.defs.table.indexes : jsonencode([i.name, [[i.partition_key, "HASH"], [i.sort_key, "RANGE"]], "ALL"])])
    )
    error_message = "The table's indexes aren't defs.json's, each keyed and projecting all attributes as it declares."
  }

  assert {
    condition = (
      aws_dynamodb_table.this.hash_key == var.defs.table.partition_key &&
      aws_dynamodb_table.this.range_key == var.defs.table.sort_key &&
      aws_dynamodb_table.this.billing_mode == "PAY_PER_REQUEST" &&
      aws_dynamodb_table.this.stream_enabled &&
      aws_dynamodb_table.this.stream_view_type == var.defs.table.stream_view &&
      one(aws_dynamodb_table.this.ttl).attribute_name == var.defs.table.ttl_attribute &&
      one(aws_dynamodb_table.this.ttl).enabled &&
      one(aws_dynamodb_table.this.point_in_time_recovery).enabled
    )
    error_message = "The table's keys, stream, TTL or point-in-time recovery aren't as defs.json declares them."
  }

  assert {
    condition = alltrue([for q in var.defs.queues : (
      aws_sqs_queue.this[q.name].fifo_queue == q.fifo &&
      aws_sqs_queue.this[q.name].visibility_timeout_seconds == q.visibility_timeout_seconds &&
      aws_sqs_queue.this[q.name].sqs_managed_sse_enabled &&
      (aws_sqs_queue.this[q.name].fifo_throughput_limit == "perMessageGroupId") == q.high_throughput &&
      (aws_sqs_queue.this[q.name].deduplication_scope == "messageGroup") == q.high_throughput &&
      (try(q.dead_letter, null) == null ? !contains(keys(aws_sqs_queue_redrive_policy.this), q.name) : (
        jsondecode(aws_sqs_queue_redrive_policy.this[q.name].redrive_policy).deadLetterTargetArn == aws_sqs_queue.this[q.dead_letter].arn &&
        jsondecode(aws_sqs_queue_redrive_policy.this[q.name].redrive_policy).maxReceiveCount == q.max_receives
      ))
    )])
    error_message = "A queue's FIFO, visibility, throughput, encryption or dead-letter queue isn't as defs.json declares it."
  }

  assert {
    condition = alltrue([for b in var.defs.buckets : (
      sort([for r in aws_s3_bucket_lifecycle_configuration.this[b.name].rule : jsonencode([
        r.id, r.status, try(one(r.expiration).days, null), try(one(r.abort_incomplete_multipart_upload).days_after_initiation, null),
        try(one(one(r.filter).tag).key, null), try(one(one(r.filter).tag).value, null),
      ])]) ==
      sort(concat(
        b.abort_uploads_after_days > 0 ? [jsonencode(["abort-incomplete-multipart-uploads", "Enabled", null, b.abort_uploads_after_days, null, null])] : [],
        [for e in b.expiry : jsonencode([e.id, "Enabled", e.days, null, try(e.tag_key, null), try(e.tag_value, null)])],
      )) &&
      aws_s3_bucket_public_access_block.this[b.name].block_public_acls &&
      aws_s3_bucket_public_access_block.this[b.name].block_public_policy &&
      aws_s3_bucket_public_access_block.this[b.name].ignore_public_acls &&
      aws_s3_bucket_public_access_block.this[b.name].restrict_public_buckets &&
      one(aws_s3_bucket_ownership_controls.this[b.name].rule).object_ownership == "BucketOwnerEnforced" &&
      one(one(aws_s3_bucket_server_side_encryption_configuration.this[b.name].rule).apply_server_side_encryption_by_default).sse_algorithm == "AES256"
    )])
    error_message = "A bucket's lifecycle rules, public access block, ownership or encryption aren't as defs.json declares them."
  }

  assert {
    condition = (
      aws_kms_key.signing.customer_master_key_spec == "ECC_NIST_P256" &&
      aws_kms_key.signing.key_usage == "SIGN_VERIFY" &&
      jsondecode(aws_iam_role_policy.scheduler.policy).Statement[0].Action == "sqs:SendMessage" &&
      jsondecode(aws_iam_role_policy.scheduler.policy).Statement[0].Resource == aws_sqs_queue.this["thresh-timers"].arn
    )
    error_message = "The signing key isn't ES256, or the Scheduler's role can do more than send to the timers queue."
  }

  assert {
    condition = alltrue([for t in concat(
      [aws_dynamodb_table.this.tags, aws_kms_key.signing.tags, aws_scheduler_schedule_group.this.tags, aws_iam_role.scheduler.tags],
      [for b in aws_s3_bucket.this : b.tags], [for q in aws_sqs_queue.this : q.tags],
    ) : lookup(t, "thresh:deployment", "") == "deploy"])
    error_message = "A resource that takes tags lacks thresh:deployment."
  }
}
