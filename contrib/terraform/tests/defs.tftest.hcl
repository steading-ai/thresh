# Every table, bucket and queue defs.json declares has its resource in the
# module, as defs declares it. Run by mise run tf:check with a mocked
# provider, so it needs neither AWS nor credentials.

mock_provider "aws" {
  mock_data "aws_caller_identity" {
    defaults = {
      account_id = "123456789012"
    }
  }
  # Plausible ARNs, which the provider checks where one resource names
  # another; a mock otherwise makes up a random string.
  mock_resource "aws_iam_role" {
    defaults = {
      arn = "arn:aws:iam::123456789012:role/mock"
    }
  }
  mock_resource "aws_dynamodb_table" {
    defaults = {
      arn        = "arn:aws:dynamodb:us-east-1:123456789012:table/mock"
      stream_arn = "arn:aws:dynamodb:us-east-1:123456789012:table/mock/stream/2026-01-01T00:00:00.000"
    }
  }
  mock_resource "aws_sqs_queue" {
    defaults = {
      arn = "arn:aws:sqs:us-east-1:123456789012:mock"
      url = "https://sqs.us-east-1.amazonaws.com/123456789012/mock"
    }
  }
  mock_resource "aws_s3_bucket" {
    defaults = {
      arn = "arn:aws:s3:::mock"
    }
  }
  mock_resource "aws_kms_key" {
    defaults = {
      arn = "arn:aws:kms:us-east-1:123456789012:key/mock"
    }
  }
  mock_resource "aws_lambda_function" {
    defaults = {
      arn = "arn:aws:lambda:us-east-1:123456789012:function:mock"
    }
  }
  mock_resource "aws_apigatewayv2_api" {
    defaults = {
      execution_arn = "arn:aws:execute-api:us-east-1:123456789012:http"
    }
  }
  mock_resource "aws_api_gateway_rest_api" {
    defaults = {
      execution_arn = "arn:aws:execute-api:us-east-1:123456789012:rest"
    }
  }
  mock_resource "aws_acm_certificate" {
    defaults = {
      arn = "arn:aws:acm:us-east-1:123456789012:certificate/mock"
    }
  }
  mock_data "aws_region" {
    defaults = {
      region = "us-east-1"
    }
  }
}

variables {
  name             = "deploy"
  package_dir      = "tests/packages"
  global_env_limit = 2
  backend          = "fake"
  edge_endpoint    = "https://edge.example.com/v3"
  domain_name      = "ci.example.com"
  zone_id          = "Z0123456789ABCDEFGHIJ"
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

run "every_function_and_mapping" {
  command = apply

  assert {
    condition     = sort(keys(output.functions)) == sort([for f in jsondecode(file("defs.json")).functions : f.name])
    error_message = "The functions aren't defs.json's."
  }

  assert {
    # IAM role names are unique in an account, so two alike fail to apply.
    condition     = length(distinct(concat([for f in output.functions : f.role_name], [output.scheduler.role_name]))) == length(output.functions) + 1
    error_message = "Two of the deployment's IAM roles share a name."
  }

  assert {
    # What each cmd/<function> refuses to start without.
    condition = alltrue(flatten([for f, vars in {
      edge      = ["THRESH_TABLE", "THRESH_BUCKET", "THRESH_KMS_KEYS"]
      api       = ["THRESH_TABLE", "THRESH_BUCKET", "THRESH_TIMERS_QUEUE_ARN", "THRESH_TIMERS_ROLE_ARN"]
      reactor   = ["THRESH_TABLE", "THRESH_BACKEND", "THRESH_EDGE_ENDPOINT", "THRESH_COMPACTION_QUEUE_URL", "THRESH_SCHEDULING_QUEUE_URL", "THRESH_EVENTS_QUEUE_URL", "THRESH_TIMERS_QUEUE_URL", "THRESH_TIMERS_QUEUE_ARN", "THRESH_TIMERS_ROLE_ARN", "THRESH_GLOBAL_ENV_LIMIT", "THRESH_KMS_KEYS"]
      scheduler = ["THRESH_TABLE", "THRESH_BACKEND", "THRESH_DEAD_LETTER_QUEUE", "THRESH_SCHEDULING_QUEUE_URL", "THRESH_TIMERS_QUEUE_URL", "THRESH_TIMERS_QUEUE_ARN", "THRESH_TIMERS_ROLE_ARN"]
      timers    = ["THRESH_TABLE", "THRESH_SCHEDULING_QUEUE_URL"]
      compactor = ["THRESH_TABLE", "THRESH_BUCKET"]
    } : [for v in vars : try(local.function_environment[f][v], "") != ""]]))
    error_message = "A function lacks a setting it needs to start."
  }

  assert {
    # OperatorService keeps pipeline schedules, which run as the timers role.
    condition     = alltrue([for sid in ["Schedules", "PassTimersRole"] : contains([for s in jsondecode(local.policies["api"]).Statement : s.Sid], sid)])
    error_message = "The API should be allowed to keep pipeline schedules and pass them the timers role."
  }

  assert {
    condition     = one([for s in jsondecode(local.policies["api"]).Statement : s.Resource if s.Sid == "Schedules"]) == "arn:aws:scheduler:us-east-1:123456789012:schedule/${output.scheduler.group}/pipeline-schedule-*"
    error_message = "The API should keep only its deployment's pipeline schedules, not the deadlines' or the reconciler's, nor another deployment's."
  }

  assert {
    # Two deployments in one account keep their schedules apart, the
    # reconciler's above all, since its name is the same in each.
    condition = alltrue(concat(
      [for f in ["api", "reactor", "scheduler"] : local.function_environment[f].THRESH_SCHEDULE_GROUP == output.scheduler.group],
      [for f in ["reactor", "scheduler"] : one([for s in jsondecode(local.policies[f]).Statement : s.Resource if s.Sid == "Schedules"]) == "arn:aws:scheduler:us-east-1:123456789012:schedule/${output.scheduler.group}/*"],
    ))
    error_message = "The functions that keep schedules should keep them in the deployment's own group, and be allowed no other."
  }

  assert {
    # The dead-letter queues no function drains, and the stream's recovery
    # queue; the scheduling DLQ is drained by the scheduler.
    condition = (
      sort(keys(aws_cloudwatch_metric_alarm.failure_queue)) == sort(["thresh-ec2-events-dlq", "thresh-events-dlq.fifo", "thresh-log-compaction-dlq", "thresh-stream-recovery"]) &&
      aws_cloudwatch_metric_alarm.failure_queue["thresh-events-dlq.fifo"].dimensions.QueueName == "deploy-events-dlq.fifo" &&
      alltrue([for a in aws_cloudwatch_metric_alarm.failure_queue : a.threshold == 0 && a.comparison_operator == "GreaterThanThreshold" && length(a.alarm_actions) == 0])
    )
    error_message = "Each queue that only fills on a lasting failure should have an alarm on its depth, notifying no one unless alarm_actions says."
  }

  assert {
    condition     = local.function_environment["scheduler"].THRESH_DEAD_LETTER_QUEUE == "deploy-scheduling-dlq.fifo"
    error_message = "The scheduler doesn't know its dead-letter queue by the deployment's name for it."
  }

  assert {
    condition = (
      local.function_environment["api"].THRESH_KMS_HASH_KEYS == module.data.keys["thresh-request-hash"].arn &&
      !strcontains(local.policies["api"], "PreviousRequestHash")
    )
    error_message = "Outside a rotation the API should derive from the current request-hash key alone."
  }

  assert {
    condition     = !contains(keys(local.function_environment["reactor"]), "THRESH_GITHUB_APP_ID") && !strcontains(local.policies["reactor"], "GitHubAppKey")
    error_message = "Without a GitHub App the reactor should report nothing, and be unable to read the app's key."
  }

  assert {
    condition = (
      !contains(keys(local.function_environment["edge"]), "THRESH_GITHUB_APP_ID") &&
      !contains(keys(local.function_environment["edge"]), "THRESH_GITHUB_APP_KEY_PARAMETER") &&
      !strcontains(local.policies["edge"], "GitHubAppKey")
    )
    error_message = "Without a GitHub App the edge should mint no GITHUB_TOKEN, and be unable to read the app's key."
  }
}

run "a_request_hash_key_rotation" {
  command = apply

  variables {
    previous_request_hash_key = "arn:aws:kms:us-east-1:111122223333:key/00000000-0000-0000-0000-000000000000"
  }

  assert {
    condition     = local.function_environment["api"].THRESH_KMS_HASH_KEYS == "${module.data.keys["thresh-request-hash"].arn},arn:aws:kms:us-east-1:111122223333:key/00000000-0000-0000-0000-000000000000"
    error_message = "During a rotation the API should derive from the current key, then the previous one."
  }

  assert {
    condition = contains([for s in jsondecode(local.policies["api"]).Statement : s.Resource if s.Action == "kms:GenerateMac"],
    "arn:aws:kms:us-east-1:111122223333:key/00000000-0000-0000-0000-000000000000")
    error_message = "During a rotation the API should be allowed kms:GenerateMac with the previous key."
  }
}

run "a_github_app_reporting_statuses" {
  command = apply

  variables {
    github_app_id = "1234"
  }

  assert {
    condition     = local.function_environment["reactor"].THRESH_GITHUB_APP_ID == "1234"
    error_message = "With a GitHub App the reactor should be told its ID."
  }

  assert {
    condition = contains([for s in jsondecode(local.policies["reactor"]).Statement : s.Resource if s.Action == "ssm:GetParameter"],
    "arn:aws:ssm:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:parameter/thresh/github/app-private-key")
    error_message = "With a GitHub App the reactor should be allowed to read the app's private key, and no other parameter."
  }

  assert {
    condition = (
      local.function_environment["edge"].THRESH_GITHUB_APP_ID == "1234" &&
      local.function_environment["edge"].THRESH_GITHUB_APP_KEY_PARAMETER == "/thresh/github/app-private-key"
    )
    error_message = "With a GitHub App the edge should be told its ID and the parameter holding its key."
  }

  assert {
    condition = [for s in jsondecode(local.policies["edge"]).Statement : [s.Action, s.Resource] if s.Sid == "GitHubAppKey"] == [[
    "ssm:GetParameter", "arn:aws:ssm:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:parameter/thresh/github/app-private-key"]]
    error_message = "With a GitHub App the edge should be allowed to read the app's private key and nothing more."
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

  # Compared apart, since a mocked provider makes up a filter's prefix
  # where the module sets none.
  assert {
    condition = alltrue([for b in var.defs.buckets : alltrue([for e in b.expiry : (
      [for r in aws_s3_bucket_lifecycle_configuration.this[b.name].rule : one(r.filter).prefix if r.id == e.id] == [e.prefix]
    ) if try(e.prefix, null) != null])])
    error_message = "A lifecycle rule that defs.json gives a prefix doesn't filter by it."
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
    condition = alltrue([for k in var.defs.keys : (
      aws_kms_key.this[k.name].customer_master_key_spec == k.spec &&
      aws_kms_key.this[k.name].key_usage == k.usage &&
      aws_kms_alias.this[k.name].name == "alias/deploy${trimprefix(k.name, "thresh")}"
    )])
    error_message = "A key isn't as defs.json declares it, or its alias isn't renamed under the deployment's name."
  }

  assert {
    condition = alltrue([for t in concat(
      [aws_dynamodb_table.this.tags, aws_kms_key.signing.tags, aws_scheduler_schedule_group.this.tags, aws_iam_role.scheduler.tags],
      [for k in aws_kms_key.this : k.tags],
      [for b in aws_s3_bucket.this : b.tags], [for q in aws_sqs_queue.this : q.tags],
    ) : lookup(t, "thresh:deployment", "") == "deploy"])
    error_message = "A resource that takes tags lacks thresh:deployment."
  }
}

run "an_artifact_retention" {
  command = apply

  module {
    source = "./modules/data"
  }

  variables {
    defs                = jsondecode(file("defs.json"))
    name                = "deploy"
    tags                = { "thresh:deployment" = "deploy" }
    deletion_protection = false
    expiry_days         = { artifact_retention_days = 7 }
  }

  assert {
    condition     = [for r in aws_s3_bucket_lifecycle_configuration.this["thresh"].rule : [one(r.expiration).days, one(r.filter).prefix] if r.id == "artifacts"] == [[7, "artifacts/"]]
    error_message = "The artifacts rule should expire objects under artifacts/ after the deployment's artifact_retention_days."
  }

  assert {
    condition     = [for r in aws_s3_bucket_lifecycle_configuration.this["thresh"].rule : one(r.expiration).days if r.id == "log-chunks"] == [3]
    error_message = "A rule that names no setting should keep the days defs gives it."
  }
}

run "the_retention_reaches_the_functions" {
  command = apply

  variables {
    artifact_retention_days = 7
  }

  assert {
    condition     = local.function_environment["edge"].THRESH_ARTIFACT_RETENTION_DAYS == "7" && local.function_environment["api"].THRESH_ARTIFACT_RETENTION_DAYS == "7"
    error_message = "The edge and the API should read the deployment's artifact_retention_days."
  }
}

run "the_functions_as_defs_declares_them" {
  command = apply

  module {
    source = "./modules/functions"
  }

  variables {
    defs               = jsondecode(file("defs.json"))
    name               = "deploy"
    tags               = {}
    package_dir        = "tests/packages"
    log_retention_days = 30
    policies           = { for f in jsondecode(file("defs.json")).functions : f.name => jsonencode({ Version = "2012-10-17", Statement = [] }) }
    environment        = { for f in jsondecode(file("defs.json")).functions : f.name => { THRESH_TABLE = "deploy" } }
    table = {
      name       = "deploy"
      arn        = "arn:aws:dynamodb:us-east-1:123456789012:table/deploy"
      stream_arn = "arn:aws:dynamodb:us-east-1:123456789012:table/deploy/stream/2026-01-01T00:00:00.000"
    }
    queues = { for q in jsondecode(file("defs.json")).queues : q.name => {
      name = q.name
      url  = "https://sqs.us-east-1.amazonaws.com/123456789012/${q.name}"
      arn  = "arn:aws:sqs:us-east-1:123456789012:${q.name}"
    } }
  }

  assert {
    condition = alltrue([for f in jsondecode(file("defs.json")).functions : (
      aws_lambda_function.this[f.name].runtime == "provided.al2023" &&
      aws_lambda_function.this[f.name].architectures == tolist(["arm64"]) &&
      aws_lambda_function.this[f.name].memory_size == f.memory_mb &&
      aws_lambda_function.this[f.name].timeout == f.timeout_seconds &&
      aws_lambda_function.this[f.name].code_sha256 == filebase64sha256("tests/packages/${f.name}.zip") &&
      aws_cloudwatch_log_group.function[f.name].retention_in_days == 30 &&
      aws_lambda_function.this[f.name].environment[0].variables.THRESH_TABLE == "deploy"
    )])
    error_message = "A function's runtime, architecture, memory, timeout, package, log retention or table isn't as defs.json and ADR 0009 declare."
  }

  assert {
    condition     = alltrue([for f in jsondecode(file("defs.json")).functions : aws_lambda_function.this[f.name].reserved_concurrent_executions == -1])
    error_message = "A function should reserve no concurrency unless reserved_concurrency names it."
  }

  assert {
    condition = alltrue([for m in jsondecode(file("defs.json")).queue_mappings : (
      aws_lambda_event_source_mapping.queue[m.queue].batch_size == m.batch_size &&
      contains(aws_lambda_event_source_mapping.queue[m.queue].function_response_types, "ReportBatchItemFailures") == m.report_batch_item_failures
    )])
    error_message = "A queue's mapping isn't as defs.json declares it."
  }

  assert {
    condition = alltrue([for m in jsondecode(file("defs.json")).queue_mappings : (
      m.maximum_concurrency > 0
      ? one(aws_lambda_event_source_mapping.queue[m.queue].scaling_config).maximum_concurrency == m.maximum_concurrency
      : length(aws_lambda_event_source_mapping.queue[m.queue].scaling_config) == 0
    )])
    error_message = "A queue's mapping isn't capped as defs.json's maximum_concurrency says."
  }

  assert {
    # The event-log writers stay under the reactor's reservation in prod.
    condition     = one(aws_lambda_event_source_mapping.queue["thresh-events.fifo"].scaling_config).maximum_concurrency == 5
    error_message = "The events queue's mapping should run at most 5 writers."
  }

  assert {
    condition = alltrue([for m in jsondecode(file("defs.json")).stream_mappings : (
      aws_lambda_event_source_mapping.stream[m.function].parallelization_factor == m.parallelization_factor &&
      aws_lambda_event_source_mapping.stream[m.function].maximum_retry_attempts == m.maximum_retry_attempts &&
      aws_lambda_event_source_mapping.stream[m.function].bisect_batch_on_function_error == m.bisect_batch_on_function_error &&
      aws_lambda_event_source_mapping.stream[m.function].starting_position == m.starting_position &&
      aws_lambda_event_source_mapping.stream[m.function].batch_size == m.batch_size &&
      sort([for f in aws_lambda_event_source_mapping.stream[m.function].filter_criteria[0].filter : f.pattern]) == sort(m.filter_criteria)
    )])
    error_message = "The stream mapping, or its filter, isn't as defs.json declares it."
  }

  assert {
    condition = alltrue([for m in jsondecode(file("defs.json")).queue_mappings : (
      aws_lambda_event_source_mapping.queue[m.queue].event_source_arn == "arn:aws:sqs:us-east-1:123456789012:${m.queue}"
      )]) && alltrue([for m in jsondecode(file("defs.json")).stream_mappings : (
      one(one(aws_lambda_event_source_mapping.stream[m.function].destination_config).on_failure).destination_arn == "arn:aws:sqs:us-east-1:123456789012:${m.on_failure}"
    )])
    error_message = "A mapping reads the wrong queue, or the stream's failures go to the wrong one."
  }
}

run "a_concurrency_reservation" {
  command = apply

  module {
    source = "./modules/functions"
  }

  variables {
    defs               = jsondecode(file("defs.json"))
    name               = "deploy"
    tags               = {}
    package_dir        = "tests/packages"
    log_retention_days = 30
    policies           = { for f in jsondecode(file("defs.json")).functions : f.name => jsonencode({ Version = "2012-10-17", Statement = [] }) }
    environment        = { for f in jsondecode(file("defs.json")).functions : f.name => { THRESH_TABLE = "deploy" } }
    table = {
      name       = "deploy"
      arn        = "arn:aws:dynamodb:us-east-1:123456789012:table/deploy"
      stream_arn = "arn:aws:dynamodb:us-east-1:123456789012:table/deploy/stream/2026-01-01T00:00:00.000"
    }
    queues = { for q in jsondecode(file("defs.json")).queues : q.name => {
      name = q.name
      url  = "https://sqs.us-east-1.amazonaws.com/123456789012/${q.name}"
      arn  = "arn:aws:sqs:us-east-1:123456789012:${q.name}"
    } }
    reserved_concurrency = { edge = 25, reactor = 0 }
  }

  assert {
    condition     = aws_lambda_function.this["edge"].reserved_concurrent_executions == 25 && aws_lambda_function.this["reactor"].reserved_concurrent_executions == 0 && aws_lambda_function.this["api"].reserved_concurrent_executions == -1
    error_message = "A function should reserve what reserved_concurrency gives it, 0 included, and one it leaves out nothing."
  }
}

run "a_reservation_for_no_function" {
  command = plan

  module {
    source = "./modules/functions"
  }

  variables {
    defs               = jsondecode(file("defs.json"))
    name               = "deploy"
    tags               = {}
    package_dir        = "tests/packages"
    log_retention_days = 30
    policies           = { for f in jsondecode(file("defs.json")).functions : f.name => jsonencode({ Version = "2012-10-17", Statement = [] }) }
    environment        = { for f in jsondecode(file("defs.json")).functions : f.name => { THRESH_TABLE = "deploy" } }
    table = {
      name       = "deploy"
      arn        = "arn:aws:dynamodb:us-east-1:123456789012:table/deploy"
      stream_arn = "arn:aws:dynamodb:us-east-1:123456789012:table/deploy/stream/2026-01-01T00:00:00.000"
    }
    queues = { for q in jsondecode(file("defs.json")).queues : q.name => {
      name = q.name
      url  = "https://sqs.us-east-1.amazonaws.com/123456789012/${q.name}"
      arn  = "arn:aws:sqs:us-east-1:123456789012:${q.name}"
    } }
    reserved_concurrency = { reacter = 25 }
  }

  expect_failures = [aws_lambda_function.this]
}
