# The native API

Thresh's native interface is a protobuf Connect API in `proto/thresh/v1`, and it is the authoritative contract (R29): the `thresh` CLI and MCP server are generated from it. `docs/adr/0006-ingress-and-native-api.md` decides its services, its scopes and how it is served. Every RPC follows Workshop's API conventions (`docs/api-conventions.md` in Workshop): `Get`, `List` and `Watch` read; every `List` pages with `page_size`, `page_token` and `next_page_token` and declares its maximum page size, 100 throughout; every mutation takes a `request_id` idempotency key; and every `Watch` resumes from a cursor with `after`. Every RPC declares the scope a token needs with `(thresh.v1.required_scope)` from `proto/thresh/v1/options.proto`.

## Authentication

Every call presents a native API token as `Authorization: Bearer <token>`, and every procedure declares the scope it needs with `(thresh.v1.required_scope)`, as the table below lists. A call without an accepted token fails `unauthenticated`, and one whose token's scope is narrower than the procedure's fails `permission_denied`, both before the handler runs (`docs/security.md`, "Native API token"). A procedure without a handler yet answers `unimplemented` once the call is admitted. `CreateToken` returns the token's bearer only in its first response: a repeat with the same `request_id` returns the token's description with an empty `bearer`. `ListTokens` reads an eventually consistent index, so a token issued or revoked a moment ago may be missing from it, or listed as it was.

## Services

**BuildService** submits builds of a pipeline, reads them and their graph of jobs, and acts on their work: `CancelBuild` stops a build's jobs, `RetryJob` runs a finished job's step again as a new attempt, and `UnblockJob` releases a block step with its fields. `GetBuildGraph` returns the latest attempt of each step in one response, at most 4,000, the most a build's pipeline uploads may give it, with an edge from each job to each job that waits for it; a wait step has no job, so the jobs after one wait for the jobs before it. `ListBuilds` pages through one pipeline's builds, newest first, filtered by branch, state and creation time, and needs `pipeline_slug` (`docs/data-model.md`, "Access patterns left out").

`SubmitBuild` creates a build from `pipeline_yaml`, or, without it, from the pipeline's `steps`, or without those from the default upload step that runs `buildkite-agent pipeline upload`. It takes the build's `env`, at most 16 KiB, a `message` of at most 64 KiB, a `commit` and `branch` of at most 1 KiB each, and `meta_data`; each step's environment is the pipeline's top-level `env`, then the build's, then the step's, each later one winning, as in [Buildkite](https://buildkite.com/docs/pipelines/configure/environment-variables#environment-variable-precedence). `GetBuild` and `ListBuilds` return a build's `env` to any token that reads it, though events leave it out, so a secret belongs in the cluster's secrets, whose values are never returned. A submission without a `branch` builds, and records, the pipeline's default branch. It takes command, wait, block and input steps; a pipeline it can't run, one with a step whose stored definition passes 256 KiB, one whose graph is too large to store, or a field past its bound fails `pipeline_unsupported` and one that doesn't parse `pipeline_invalid`, each naming the step or field. Its response, and `CancelBuild`'s, `RetryJob`'s and `UnblockJob`'s, is what the call wrote, committed in the same transaction as the call's receipt, so a repeat with the same `request_id` answers alike. A refusal names its reason from `BuildErrorReason`: `pipeline_not_found`, `build_ended`, `job_not_retriable`, `job_not_blocked` or `fields_invalid`.

A token restricted to pipelines can't tell a build, job or pipeline outside them from one that doesn't exist: each procedure answers `not_found` for it.

A build also starts from a GitHub webhook delivery of a push or a pull request, which `/webhooks/github` receives outside the native API, verified by the webhook's secret rather than a token (`docs/webhooks.md`).

**JobService** reads job attempts, one at a time or as one build's pages filtered by queue and state. A job that hasn't started carries a `wait_reason`: no queue matches its agent rules, its dependencies, its concurrency group, a person to unblock it, or capacity.

**LogService** reads a job's log. `GetLog` is a byte-range read, not a paged list: it takes an `offset` and a `max_bytes` clamped to 1 MiB, and returns the bytes, the `next_offset`, any gaps no chunk covers, and a `cursor` that `WatchLog` accepts as `after`, so a client can read the log so far and then follow it.

**EventService** streams changes to builds and jobs, filtered by build or pipeline, each with a cursor to resume from.

**ArtifactService** lists a build's artifacts, filtered by job and path glob, and returns a short-lived URL that downloads one.

**ReportService** lists what a build's jobs reported about it: annotations, highest priority first, and errors the jobs captured.

**CapacityService** reads the limits that bound how many execution environments run at once, how much of each is in use with how many jobs wait for it, and the month's estimated spending against its limit. The estimate is not a bill, and every response that shows one carries a `disclaimer` saying so. `GetUsage` answers the global counter, then the queue's and the pipeline's when the request names them. A scope's `waiting_jobs` counts the runnable jobs its fair-share items hold: every queue's for the global scope, and the pipeline's in each queue of its cluster for a pipeline. Those jobs' `wait_reason` is `waiting for capacity`. A scope whose `in_use` has reached its limit holds them back, but so may the spending limit, and a job counts here from the moment it is runnable until the scheduler reserves its environment, whatever the limits. The counts are the installation's, whatever pipelines the token may read: a token restricted to some pipelines still sees every pipeline's jobs in the global and queue totals, though never which pipelines they belong to, and a `pipeline_slug` outside its pipelines answers `not_found`.

**OperatorService** configures the installation: pipelines, clusters and queues, limits, the spending limit, queue prices, cluster secrets, whose values are written but never returned, and pipeline schedules. It reads and terminates execution environments, and issues, lists and revokes API tokens, returning a token only when it is issued. A delete refuses what is still referenced, `failed_precondition` with reason `still_referenced` and each reference in metadata `references.<n>`: a cluster with queues, pipelines or secrets, a queue with environments that haven't ended, jobs executing or runnable jobs, naming the jobs its environments hold, and a pipeline with builds that haven't ended, secrets or schedules. Jobs placed on a queue that are still pending don't refuse its delete. Such a job that becomes runnable afterwards is found queueless when a scheduling pass would reserve it: it returns to waiting, unplaced, with the reason that its queue no longer exists, and is placed on a queue its agents rules match, at once or when one is created, as a job no queue matched at its creation is. A deleted pipeline's builds and jobs answer `not_found`, since a read is allowed by its pipeline. `ListEnvironments` lists only environments that haven't ended, newest first, whatever its `live` says, since no index lists those that have; `GetEnvironment` reads any environment, strongly. A secret belongs to a cluster or a pipeline, named by `cluster_id` or `pipeline_slug`, exactly one of them; its value is input only, never answered, and absent from every receipt. A pipeline with secrets refuses its delete, as a cluster does. `TerminateEnvironment` starts draining a live environment, as an agent's stop does: teardown then terminates it, and a job it was running ends `lost`. An environment already draining or ended is answered as it is, unchanged. A pipeline schedule builds its pipeline at the times its cronline names, as Buildkite's scheduled builds do: five crontab fields or a macro such as `@daily`, then an optional IANA time zone, UTC when omitted. It may restrict the day of the month or the day of the week, not both: crontab would fire when either matches, or with a step in one of them when both do, and EventBridge Scheduler can express neither. A cronline whose days no month has, such as `0 0 30 2 *`, is refused. Zones are IANA names; a UTC offset such as `+09:00` is refused. Its build is of its branch, its pipeline's default unless it names one, at `HEAD` unless it names a commit, with its label as the message unless it gives one, and its jobs see `BUILDKITE_SOURCE=schedule`. Schedules need the `operate` scope, as pipelines do, and a schedule is named through its pipeline, so another pipeline's slug finds none; a pipeline keeps at most 20. Disabling one keeps it without building; an update whose mask names `enabled` without setting it enables the schedule, since that is the field's default. An update that changes nothing writes nothing. A deployment whose API has no timers queue answers the schedule procedures `unimplemented`.

Configuration goes through the same use cases as the seed file (`internal/domain/config`), so a change validates alike from either, and a refused one fails `config_invalid` with each problem in metadata as `problems.<n>`. A name already taken fails `name_taken`. `Update<Resource>` follows AIP-134: it changes the fields `update_mask` names, or without one the fields the request sets, and a template it names is replaced whole. Fields marked `IMMUTABLE` may be named only with the value they already have. A queue's limit and price, and a pipeline's limit, aren't fields of the resource: `SetLimits` and `SetPrices` set them and `CapacityService` reads them. `SetLimits` and `SetPrices` take at most 100 entries. They check every entry before writing any, so a missing queue or pipeline or an invalid value is refused with metadata `field` naming the entry, such as `limits[2].queue_id`, and nothing set. They then write each entry on its own, in order, with the call's receipt on the last, so a change made concurrently that fails a later write leaves the earlier entries set, and a retry sets them again. `SetSpendingLimit` needs the global limits set, by the seed file or `SetLimits`. A list filtered by an unknown `cluster_id` answers `not_found`. Lists answer in order of creation and read an eventually consistent index, so an entity created a moment ago may be missing; gets are strongly consistent. An `operate` token is never restricted to pipelines, so every pipeline is visible to it. A pipeline's `steps` are the YAML a build submitted without `pipeline_yaml` runs; without them it runs the default upload step.

## RPCs

Scope is the lowest scope whose token may call the RPC; each scope implies those before it. Streaming RPCs are served from the `stream` base URL (ADR 0006, "Topology"). Destructive RPCs carry Workshop's destructive marker, which the MCP server reports as `destructiveHint`.

| RPC | Scope | Streaming | Destructive |
|---|---|---|---|
| `BuildService.GetBuild` | read | no | no |
| `BuildService.ListBuilds` | read | no | no |
| `BuildService.GetBuildGraph` | read | no | no |
| `BuildService.SubmitBuild` | submit | no | no |
| `BuildService.CancelBuild` | submit | no | yes |
| `BuildService.RetryJob` | submit | no | no |
| `BuildService.UnblockJob` | submit | no | no |
| `JobService.GetJob` | read | no | no |
| `JobService.ListJobs` | read | no | no |
| `LogService.GetLog` | read | no | no |
| `LogService.WatchLog` | read | server | no |
| `EventService.WatchEvents` | read | server | no |
| `ArtifactService.ListArtifacts` | read | no | no |
| `ArtifactService.GetArtifactDownloadUrl` | read | no | no |
| `ReportService.ListAnnotations` | read | no | no |
| `ReportService.ListJobErrors` | read | no | no |
| `CapacityService.GetLimits` | read | no | no |
| `CapacityService.GetUsage` | read | no | no |
| `CapacityService.GetSpendingEstimate` | read | no | no |
| `OperatorService.GetPipeline` | operate | no | no |
| `OperatorService.ListPipelines` | operate | no | no |
| `OperatorService.CreatePipeline` | operate | no | no |
| `OperatorService.UpdatePipeline` | operate | no | no |
| `OperatorService.DeletePipeline` | operate | no | yes |
| `OperatorService.GetCluster` | operate | no | no |
| `OperatorService.ListClusters` | operate | no | no |
| `OperatorService.CreateCluster` | operate | no | no |
| `OperatorService.UpdateCluster` | operate | no | no |
| `OperatorService.DeleteCluster` | operate | no | yes |
| `OperatorService.GetQueue` | operate | no | no |
| `OperatorService.ListQueues` | operate | no | no |
| `OperatorService.CreateQueue` | operate | no | no |
| `OperatorService.UpdateQueue` | operate | no | no |
| `OperatorService.DeleteQueue` | operate | no | yes |
| `OperatorService.SetLimits` | operate | no | no |
| `OperatorService.SetSpendingLimit` | operate | no | no |
| `OperatorService.SetPrices` | operate | no | no |
| `OperatorService.GetEnvironment` | operate | no | no |
| `OperatorService.ListEnvironments` | operate | no | no |
| `OperatorService.TerminateEnvironment` | operate | no | yes |
| `OperatorService.GetSecret` | operate | no | no |
| `OperatorService.ListSecrets` | operate | no | no |
| `OperatorService.CreateSecret` | operate | no | no |
| `OperatorService.UpdateSecret` | operate | no | no |
| `OperatorService.DeleteSecret` | operate | no | yes |
| `OperatorService.GetSchedule` | operate | no | no |
| `OperatorService.ListSchedules` | operate | no | no |
| `OperatorService.CreateSchedule` | operate | no | no |
| `OperatorService.UpdateSchedule` | operate | no | no |
| `OperatorService.DeleteSchedule` | operate | no | yes |
| `OperatorService.CreateToken` | operate | no | no |
| `OperatorService.ListTokens` | operate | no | no |
| `OperatorService.RevokeToken` | operate | no | yes |
