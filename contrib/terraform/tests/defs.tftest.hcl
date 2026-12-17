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
    tags                = {}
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
      aws_dynamodb_table.this.stream_view_type == var.defs.table.stream_view &&
      one(aws_dynamodb_table.this.ttl).attribute_name == var.defs.table.ttl_attribute &&
      one(aws_dynamodb_table.this.point_in_time_recovery).enabled
    )
    error_message = "The table's keys, stream, TTL or point-in-time recovery aren't as defs.json declares them."
  }

  assert {
    condition = alltrue([for q in var.defs.queues : (
      aws_sqs_queue.this[q.name].fifo_queue == q.fifo &&
      aws_sqs_queue.this[q.name].visibility_timeout_seconds == q.visibility_timeout_seconds &&
      (try(q.dead_letter, null) == null) == !contains(keys(aws_sqs_queue_redrive_policy.this), q.name)
    )])
    error_message = "A queue's FIFO, visibility or dead-letter queue isn't as defs.json declares it."
  }

  assert {
    condition = alltrue([for b in var.defs.buckets : (
      length(aws_s3_bucket_lifecycle_configuration.this[b.name].rule) == 1 + length(b.expiry) &&
      aws_s3_bucket_public_access_block.this[b.name].block_public_policy
    )])
    error_message = "A bucket's lifecycle rules or public access block aren't as defs.json declares them."
  }
}
