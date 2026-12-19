# Data model

Thresh keeps all state in one DynamoDB table, `thresh` (ADR 0001). This page defines:

- the table's keys and indexes;
- the formats of key values;
- the versioning rule;
- the reservation and release transactions;
- hot keys;
- TTL use;
- the access patterns this model deliberately leaves out.

`internal/infra/defs` holds the same keys and indexes as data, and a `unit` spec fails if the two disagree.

## Table

- Name: `thresh`. Capacity: on demand.
- Primary key: partition key `pk` and sort key `sk`, both strings.
- Stream: `NEW_AND_OLD_IMAGES`, consumed by the reactor (ADR 0003).
- TTL attribute: `expires_at`, epoch seconds.

Everything lives in one table rather than one per entity, for two reasons:

- the reservation transaction spans counters, a job, an environment and the spending ledger;
- ADR 0003 makes the table's stream the single source of events.

A second table would need a second stream and a second event-source mapping.

## Formats

- **IDs** are ULIDs, unless the agent protocol fixes them: job and agent IDs are UUIDs (`docs/specs/`).
- **Placeholders** in angle brackets stand for IDs or values.
- **`<n10>`** is a non-negative integer zero-padded to 10 digits.
- **Timestamps** in sort-key positions are RFC 3339 in UTC with exactly three fractional digits, such as `2026-12-03T09:12:12.257Z`. They sort as strings in time order. These are `next_due`, `reconciled_at`, `runnable_at`, and `scheduled_at` inside `runnable_sk`.
- **Money** is an integer number of micro-dollars.

## Keys

| Item | pk | sk | Notes |
|---|---|---|---|
| organization config | `ORG` | `CONFIG` | singleton: interval knobs (ADR 0006), default timeouts, the monthly spending limit (`spending_limit`) and the global limits' `version`; written with the global counter's limit in one transaction. The same transaction sets `operator_set` on the global counter; until then a starting reactor sets the counter's limit from its own configuration, and after that only the operator's write changes it. A starting reactor reads the counter first and writes it only when it is missing or that limit differs, since every reservation and release holds it in a transaction that a plain write conflicts with |
| cluster | `CLUSTER#<clusterID>` | `CLUSTER` | carries its name, an optional `description`, and `default_queue`, the ID of the queue a job with no queue rule targets, set and removed in that queue's own transaction on the condition that no other queue holds it; `children` counts its queues and pipelines, added to and taken from in each one's create and delete, and a cluster's delete is conditioned on none being left; `children_counted` marks a cluster created with the count, whose delete it decides, where for one created before it the `by_parent` index decides |
| cluster name | `ORG` | `CLUSTERNAME#<name>` | holds the cluster's ID; created with the cluster on the condition that it doesn't exist, so names are unique, and moved in the transaction that renames the cluster |
| queue | `QUEUE#<queueID>` | `QUEUE` | carries its cluster ID, key, optional `description`, default flag, environment template with its agent `tags` and the `backend` it names, absent for the deployment's default, its `hourly_price_micros` and `expected_minutes` for the spending estimate, `workload_identity` when its jobs get AWS credentials (`docs/security.md` "Workload identity"), and a copy of its limit |
| queue key | `CLUSTER#<clusterID>` | `QUEUEKEY#<key>` | holds the queue's ID; created with the queue on the condition that it doesn't exist, so a key is unique within its cluster. Placement reads a cluster's queues by a strongly consistent query of these items and a strongly consistent get of each queue, not through `by_parent`, which lags, so it sees every queue written before the read (`internal/store/items/targeting.go`) |
| pipeline | `PIPELINE#<pipelineID>` | `PIPELINE` | carries its slug, its optional display `name` and `steps`, the YAML a build submitted without its own runs, its cluster ID, repository, provider and default branch, which every job payload reads, its default priority, its command steps' `default_timeout_minutes` and `maximum_timeout_minutes`, the `oidc_audiences` its jobs' OIDC tokens may name, its `skip_queued_branch_builds` and `cancel_running_branch_builds` settings and their `_filter`s (`docs/webhooks.md`, "Superseded builds"), a copy of its limit, and `next_build_number`, incremented by a conditional update, with `last_build_at`, when that build was submitted, which says whether a number the `by_parent` index doesn't list is still lagging or was removed by retention when the pipeline is deleted |
| pipeline slug | `ORG` | `PIPELINESLUG#<slug>` | holds the pipeline's ID; created with the pipeline on the condition that it doesn't exist, so slugs are unique |
| limit | `CAPACITY#<scope>` | `COUNTER` | not an item: a limit is the `limit` attribute of its scope's capacity counter, so one condition can compare the two, and has none when the scope is unlimited; the queue and pipeline items keep a copy, written in the same transaction, for reading the configuration back |
| capacity counter | `CAPACITY#<scope>` | `COUNTER` | `<scope>` is `GLOBAL`, `QUEUE#<queueID>` or `PIPELINE#<pipelineID>`; `in_use` counts environments from reservation until they end (R11); a queue's counter also holds `rounds`, the reservations scheduling passes committed in it, and `backoff_until`, an RFC 3339 time before which a pass reserves nothing (ADR 0005, "Fairness" and "Interplay"); created with `in_use = 0` in the transaction that creates its queue or pipeline |
| fair share | `SHARE#<queueID>` | `PIPELINE#<pipelineID>` | the pipeline's environments in the queue (`envs`), its runnable jobs in the queue (`runnable`), `since` and `eligible` (ADR 0005, "Fairness"); `runnable + 1`, with the job's `runnable_ppk` set, in every transition into `runnable` (`dependencies_met` from `pending` or `waiting`, `slot_acquired`, and `requeue` from `provisioning`), and `runnable - 1`, with `runnable_ppk` removed, in every transition out (`reserve`, `cancel` and `expire`), each in the job's own transaction; `capacity.Audit` recomputes `envs` from the environments and `runnable` from the jobs, and reports each share that differs, as `threshctl capacity -audit` prints it; created by the first update that touches it, and deleted by the pass, conditioned on `runnable = 0 AND envs = 0`, once both reach zero |
| executing counter | `EXECUTING#<scope>` | `COUNTER` | `<scope>` is `QUEUE#<queueID>` or `PIPELINE#<pipelineID>`; `in_use` counts jobs from `acquired` until terminal (R11), updated in the acquire transaction and in every transition from `acquired`, `running`, `canceling` or `timing_out` into `finished`, `lost`, `canceled` or `timed_out`; it limits nothing |
| concurrency group | `CONCURRENCY#<group>` | `COUNTER` | Buildkite `concurrency_group`: `holders`, the string set of the IDs of the jobs holding its slots, and `by_parent` keys listing it under `CONCURRENCY` (R15; "Concurrency slot") |
| activity shard | `ACTIVITY#<0-15>` | `COUNTER` | the 16 shards counting non-terminal builds and environments (ADR 0003): `#count`, added to by 1 in the transaction that creates a build or reserves an environment, and taken from by 1, conditioned on `#count > 0`, in the one that ends it, each in the shard its ID's FNV-1a hash names modulo 16 (`items.ActivityKey`); a build a retry reopens adds 1 again |
| build | `BUILD#<buildID>` | `BUILD` | `env`, the environment it was submitted with, which every step's environment merged at submission; `started_at`, set once, by the first write that moves it to `running` or `failing`, which a job starting brings about, or to a terminal state, and `finished_at`, set by each write that moves it to a terminal state and removed by a retry that reopens it, so a build that goes straight from `scheduled` to an outcome has both, as Buildkite's build does; `blocked_state` holds a blocked build's severity; `cancel_reason` and `canceled_by` the first cancellation that moved it to `canceling` or `canceled`; a trigger step's child build has `source` `trigger_job`, `triggered_from_build_id` and `triggered_from_job_id` naming the build and job that created it, and `trigger_depth`, how deep it is in its chain of triggered builds, which the trigger depth limit is counted against; `origin_branch` and `origin_pull_request`, the branch of the build that began its chain of triggered builds and whether a pull request started that build, its own for a submitted build and its parent's for a triggered one, which its jobs' workload sessions are tagged with (`docs/security.md`); the item holds no pipeline definition: each step's is in its step item, and the graph in the build graph item, so a definition of any size is spread over items that each stay under DynamoDB's 400 KB limit, with `env` at most 16 KiB (`build.MaxEnvBytes`), `message` at most 64 KiB (`build.MaxMessageBytes`), and `commit` and `branch` at most 1 KiB each (`build.MaxRefBytes`), which submission refuses past |
| step | `BUILD#<buildID>` | `STEP#<stepID>` | `definition` holds the step as `internal/pipeline` encodes it to JSON, from which acquire builds the job payload; `node` is the ID of the graph node whose jobs include the step's, from which `step get` reads the graph item and that node's jobs alone, a matrix or parallel step's siblings among them, and none for a node an upload's graph hasn't committed yet, reading the build's whole snapshot only for a step written without it; submission, and a pipeline upload when it is applied, refuse a step whose definition, with its environment inherited, passes 256 KiB (`build.MaxStepBytes`) |
| build graph | `BUILD#<buildID>` | `GRAPH` | the build's `dag.Graph` as JSON, built at creation and extended by each applied pipeline upload (`docs/dependencies.md` "Uploads"), and for each node the IDs of its jobs' latest attempts, each job's `soft_fail`, whether the step has a concurrency group and the step's `retry` attribute as JSON. It is an item of its own so that the build item's frequent writes don't each pay for the graph's size. Every evaluation conditions its writes on the graph's `version`, so a change to the graph, such as an upload inserting steps or a retry naming a new latest attempt, bumps it. A graph that, with the item's node records, would take more than 300 KB of JSON (`items.GraphInline`) is kept in the store bucket under `graphs/`, outside every prefix a job's session reaches, and the item holds its key in `graph_key` in place of `graph`; the object's key, `graphs/<buildID>/<n10 version>-<sha256>.json`, names its content and the graph item's version it was written for, so a write that loses its race on the graph's version never changes an object an item names, and once the item is at that version or past it, no write will name the object. Such objects are tagged `thresh-object=graph-retired`, which the store bucket's `retired-graphs` lifecycle rule (`defs.RetiredGraphs`) expires a day later, the day leaving a reader that read the item before time to fetch what it named: the object an upload's write replaced, once that write commits, and the object a write put whose transaction failed, once the item is at its version with another key. The object the item names is never tagged, and builds don't expire, so it stays with them; an object is kept untagged when no write can be shown never to name it: one a write put before its function stopped, before it committed; one a build's creation put when its transaction failed, since no graph item exists to show the version taken; and one an upload's apply put when the build ended or the upload was settled before it committed, with the item still behind its version. The node records always stay in the item, and a build whose records alone would pass 380 KB (`items.MaxGraphRecords`) is refused, so the item stays under DynamoDB's 400 KB limit |
| job | `JOB#<jobID>` | `JOB` | one item per attempt: a retry is a new job with a new ID and `retry_of` set, as in Buildkite, written with the `retried_by` link on the job it retries and the graph's naming it its node's latest attempt in one transaction (`internal/domain/build/retry.go`), and placed as a new job with its job's `agents` rules would be, against its cluster's queues as they are when the retry is written, so a queue removed or changed since leaves it waiting; `auto_retries`, for each of its step's automatic retry rules, the retries that rule made before this attempt, which each rule's `limit` is counted against; `retry_reason` and `retry_actor` on an attempt made by hand; the server's receive times of its accepted acquire, start and finish, and the `started_at` and `finish` the agent reported, against which a replayed start or finish is compared (R8); `ended_at`, the server's time of the write that made it terminal, from which a log tail waits out the chunks still in flight (`docs/adr/0008-log-storage.md`, "Compaction"); its pipeline's `cluster_id`, the merged `agents` rules of its step and pipeline, and the `queue_id` they resolved to, or, when no queue of the cluster matches them, a `wait_reason` instead: such a job waits when its dependencies are met, never runnable, until a queue change places it (`internal/domain/targeting`, R14); `cancel_reason` and `canceled_by`, the first cancellation that moved it to `canceling` or `canceled`; a job its termination grace ended has the `finish` exit status `-1`, with no `finished_at`; `timeout_minutes`, its effective timeout, and `timeout_cap_minutes`, the lower of its pipeline's and the organization's maximums, which caps a later change of its timeout, both set by its acquire and absent for none; a trigger step's job has `triggered_build_id`, the child build it created, written in the child's transaction, or `trigger_error`, why it created none; `promise`, the `exit_status` and `reason` of a failure it promised, which its finish can't improve on, so a finish whose status the promise replaced holds the promised status (Q-007-10); `captured_errors`, the number of error reports it stored, raised in each report's transaction while it is under the quota (Q-007-06) |
| captured error | `JOB#<jobID>` | `ERROR#<idempotency key>` | one error report of the job: `code`, `message`, `timestamp` in UTC when the reporter gave one, and `received_at`; created on the condition that it doesn't exist, so a repeated key is stored once, in the transaction that raises its job's `captured_errors` (Q-007-06) |
| unplaced job | `CLUSTER#<clusterID>` | `UNPLACED#<jobID>` | marks a job with a `wait_reason` in its cluster's partition, written with it, or with the update that returns a runnable job whose queue no longer exists to waiting, and deleted in the transaction that places it, so a queue change reads the cluster's unplaced jobs with one strongly consistent query. The job's insert, or its update to unplaced, is handled too: it resolves the job again against the cluster's queues as they are then, which places a job whose creator read the cluster before a matching queue was written, and whose marker that queue's change read before it existed |
| pipeline schedule | `SCHEDULE#<pipelineID>` | `ID#<scheduleID>` | one of a pipeline's cron schedules (ADR 0003, "Pipeline schedules"): its label, cronline, branch, commit, message, environment, `enabled`, and `epoch`, which counts its writes so a timer of an older one is dropped |
| secret record | `SECRET#<kind>#<scopeID>` | `KEY#<key>` | a cluster's or a pipeline's secret, never its value (`docs/security.md`, "Secrets"): its kind, scope ID, key, `created_at`, `updated_at`, and `written`, false between a write's record and its value |
| environment | `ENV#<envID>` | `ENV` | bound to one job attempt (R1); carries its agent's ID once registered and its agent's last heartbeat, which changes no version, and which, while the environment is `bound`, also arms its heartbeat-loss deadline again from the heartbeat's time; its job's pipeline ID, whose share item counts it until it ends; `holds`, the `<scope>` of each capacity counter its reservation incremented, which its release decrements; and the spending its reservation counted, `spend_month`, `spend_estimate`, `hourly_price_micros` and `reserved_at`, which its release replaces in that month's ledger with its actual cost. Its release also records `ended_at`, the server's time of that write |
| agent registration | `AGENT#<agentID>` | `AGENT` | carries the environment ID and what the agent registered with; created by `register` in one transaction with the environment's move to bound, and rewritten by a repeat registration; connect and disconnect set its connection without changing its version |
| credential | `CRED#<sha256 of token>` | `CRED` | maps a token hash to its subject, scope and expiry, a native API token's `pipelines`, and `revoked_at` once revoked; tokens are stored only as hashes (R27) |
| credential reference | `ENV#<envID>` | `CRED#<kind>#<sha256 of token>` | lists an environment's credentials in its partition, so revoking them is a strongly consistent query, never a read of an eventually consistent index; created in the transaction that creates its credential |
| live agent token | `ENV#<envID>` | `LIVE#agent` | the hash of the environment's live agent access token; a registration creates the new token, revokes the old one and moves this item in one transaction, conditioned on the hash it read, so concurrent registrations leave one live token |
| native API token | `TOKEN#<tokenID>` | `TOKEN` | a native API token's description, scope, pipelines, expiry, `created_at`, `revoked_at` and hash, listed under `ORG#TOKENS` by ID, a ULID, so in order of creation to the millisecond; created with its credential in one transaction, and revoked with it in another, each conditioned on its not being revoked already (`docs/security.md`, "Native API token") |
| log | `LOG#<jobID>` | `LOG` | written when a compaction claims the log, with `state` `compacting`, the compaction's `claim` token and `claim_until`, and again when it has compacted it, with `state` `compacted`, its `claim`, the compacted log's and its offset table's S3 keys, its length and its gaps; a log with no such item, or one still compacting, is live (ADR 0008) |
| log chunk | `LOG#<jobID>` | `CHUNK#<n10 sequence>` | `offset`, `size`, `sum` (the SHA-256 of the uncompressed bytes, which tells a repeat from another chunk under the sequence), and the gzip body in `data` when it is at most 7 KiB, else the S3 key of the object holding it in `object`; keyed on `sequence` so a repeated upload is a conditional put that loses (R10); `expires_at` set at upload, past the job's end and the compactor's window (ADR 0008) |
| log order marker | `LOG#<jobID>` | `UNORDERED` | `expires_at`, the chunks' expiry; present when an upload found its chunk's bytes out of order with a neighbour's, which sends live reads through the full layout (`docs/adr/0008-log-storage.md` "Read and tail") |
| event log | `EVENTS#<pipelineID>` | `LAST` | `last`, the sequence of the pipeline's last event; moved from its old value in the transaction that writes each batch of events, so a pipeline's events are numbered without gaps (`docs/adr/0003-events-and-deadlines.md` "Event history") |
| event | `EVENTS#<pipelineID>` | `EVENT#<n10 sequence>` | one change to a build or a job of the pipeline that `WatchEvents` follows: `build_id`, `kind` (`build` or `job`), `subject_id`, the subject's `state` and `version` after the change, `occurred_at`, and `expires_at` seven days on |
| event subject | `EVENTS#<pipelineID>` | `SUBJECT#<kind>#<subjectID>` | `version`, the latest version of the build or job the log holds an event for, `sequence`, that event's, and `expires_at`; written in the transaction that appends the subject's events, on the condition that it doesn't exist or holds a lower version than the first of them, so a change published twice, or after a newer one, is logged once and in version order |
| artifact | `BUILD#<buildID>` | `ARTIFACT#<artifactID>` | in the build's partition, because agents search artifacts across a build; carries the job, step and batch IDs, what the agent described (`path`, `absolute_path`, `file_size`, `sha1sum`, `sha256sum`, `content_type`, and for a custom destination `upload_destination` and `url`), `created_at`, and `state`, `new` until an update moves it once to `finished` or `error`; a finished one in Thresh's storage reads as `expired` once it is `artifact_retention_days` old, which no write records (`docs/deployment.md` "Artifact retention"); a Buildkite-hosted one carries its storage `object_key`, and a multipart one its `upload_id` and number of `parts` |
| artifact batch | `BUILD#<buildID>` | `ARTIFACTBATCH#<batchID>` | keyed by the agent's batch `id`, so a repeated create finds it; written with its artifacts in one transaction, on the condition that it doesn't exist, and carries the creating job, the `hash` of the request, which a repeat must match, and the `artifact_ids` in request order |
| meta-data entry | `BUILD#<buildID>` | `META#<key>` | build-scoped `key` and `value`; a submission writes the build's `meta_data` with it, and an unblock writes its fields' entries in the job's transaction |
| annotation | `BUILD#<buildID>` | `ANNOTATION#<scope>#<context>` | one per scope and context, where `<scope>` is `build`, or `job#<jobID>` for a job-scoped one, which carries `job_id`; with `context`, `style`, `priority`, `created_at`, `updated_at`, `version`, `size`, the body's length, and in `body` its first 256 KiB as binary; replaced or appended in place by a transaction conditioned on the `version` it read (Q-011-06, Q-011-07) |
| annotation body part | `BUILD#<buildID>` | `ANNOTATIONPART#<n>#<scope>#<context>` | part `n`, from 1, of a body longer than 256 KiB, which keeps each item under DynamoDB's 400 KB; written and deleted in the transaction that writes or deletes its annotation, so a 1 MiB body takes four items |
| cache entry | `CACHE#<clusterID>#<registry>#<pipelineID>` | `ENTRY#<paths hash>#<value hash>/…/` | a committed cache entry in its scope's partition: `target_paths`, `cache_key` with each part's `mandatory`, the archive's `algorithm`, `digest`, `file_size` and `compression`, `platform`, `upload_id`, `committed_at` and `expires_at`. Each hash is the first 64 bits of a SHA-256 in hex, the paths' over the sorted set, so the entries whose keys start with some parts share a sort key prefix, which retrieve's fallback reads as a range; a read compares the stored paths and values, so a collision is a miss (`docs/compatibility/decisions.md` Q-013-06) |
| cache upload | `CACHEUPLOAD#<uploadID>` | `CACHEUPLOAD` | a created cache entry's fields and `committed`, which commit sets in the transaction that writes the entry, on the condition that it was false; kept until `expires_at`, 24 hours after the create, so a repeated commit is recognised (Q-013-10) |
| pipeline upload | `UPLOAD#<jobID>#<uuid>` | `UPLOAD` | the build, a digest of the request body, `replace`, the uploaded pipeline as gzipped JSON, `state` (`pending`, `applied`, `rejected` or `failed`), `message`, `accepted_at` and `staged`, the number of jobs an apply wrote; keyed on the uploading job and the agent's `uuid`, so a repeated upload is found, not reapplied, and one job never reaches another's. The step, job and marker items an apply writes carry `staged_by`, the upload's partition key, so a retry may overwrite them and a rejection may remove them |
| idempotency receipt | `RECEIPT#<principal>#<key>` | `RECEIPT` | records a replayable request's outcome (R8), `hash` of the request and `response`, written in the transaction of the request's work (`Tx.Receipt`), so a transaction that fails leaves none; `<principal>` is the native API token's `token:<tokenID>`, or for a `step.update` the calling job's `job:<jobID>` or environment's `env:<envID>`, and `<key>` hashes the procedure and the request's ID (`request_id`, or `idempotency_uuid`), so two principals' keys never collide; `expires_at` is the time to live, which only lets the table delete it, and a receipt still held is honoured |
| spending ledger | `SPEND#<yyyy-mm>` | `LEDGER` | the month's `estimate` and `limit`, both in micro-dollars (R18); the organization's limit change sets the current month's `limit` in the same transaction, and no `limit` means none |
| spending reservation | `SPEND#<yyyy-mm>` | `RESERVATION#<envID>` | one environment's estimate, with its `hourly_price_micros` and `reserved_at`, deleted when the environment ends |
| timer epoch | the guarded item's `pk` | the guarded item's `sk` | not an item: `deadline.<kind>.epoch` and `deadline.<kind>.due` are attributes of the job, environment or build a deadline guards (ADR 0003), each one top-level attribute whose name holds dots, not a nested map. A transition that arms a kind adds 1 to its epoch and sets its due time, and one that disarms it adds 1 and removes the due time, in the transition's own conditional write; an item created armed starts at epoch 1. A heartbeat while the environment is `bound` is the one other write that arms a kind: it adds 1 to `deadline.heartbeat_loss.epoch` and sets its due time, conditioned on the state, without changing the version. `state.TimerKind.Entity` names the entity each kind guards, so a job's acquire, which ends its environment's acquire window, writes the environment's attributes in the acquire's transaction. A kind whose duration the deployment doesn't configure is never armed, and its disarm only removes a due time some other writer set (`internal/store/deadlines.go`). The job timeout takes its duration from the job instead (`state.TimerKind.OwnDuration`): the start arms it at the start's receive time plus `timeout_minutes`, a change of the timeout arms it again from the same start, and every disarm moves its epoch on. The same write keeps `next_due`, with `due_pk`, so the `due` index lists the item (`store.Table.DeadlinesAt`): no later than the item's earliest due time, or, for a deadline already overdue when a write that couldn't see it set `next_due`, than that write's time. A move that knows every due time the item keeps, because the kinds it may leave armed (`state.Timers.Held`) are none, sets `next_due` to the earliest it arms, or removes `next_due` and `due_pk` when it arms none and disarms some. A move that may leave a kind armed at a due time it doesn't know sets `next_due` to the earlier of its own time and what it arms, and leaves it when it only disarms. A heartbeat moves its due time later and leaves `next_due`, so the sweep lists a live environment once each heartbeat-loss window to set it again; a change of the job's timeout sets it to the earlier of its own time and the new due time. The reconciler's sweep sets `next_due` to the earliest due time it hasn't dealt with, or removes both, conditioned on the item's due times being as it read them (`items.Sweeps.Settle`) |

## Indexes

Every index is a GSI with string keys and `ALL` projection. An index's key attributes are set only on the items it serves, so every index is sparse.

| Index | Partition key | Sort key | Serves |
|---|---|---|---|
| `by_parent` | `parent_pk` | `parent_sk` | listing children: concurrency groups by name, for the reconciler (`CONCURRENCY`, `<group>`); builds of a pipeline by number (`PIPELINE#<id>`, `BUILD#<n10>`); jobs of a build (`BUILD#<id>`, `JOB#<stepID>#<n10 attempt>`); environments of a job (`JOB#<id>`, `ENV#<envID>`); queues of a cluster by key (`CLUSTER#<id>`, `<key>`); the organization's clusters by name (`ORG#CLUSTERS`, `<name>`), pipelines by slug (`ORG#PIPELINES`, `<slug>`) and operator tokens (`ORG#TOKENS`) |
| `runnable` | `runnable_pk` | `runnable_sk` | a scheduling pass's candidates: `RUNNABLE#<queueID>`, sorted by `<n10 2147483647 minus priority>#<scheduled_at>#<n10 upload order>#<jobID>`, Buildkite's dispatch order (ADR 0005, "Fairness"); set when a job becomes `runnable` and removed at every transition out |
| `runnable_pipeline` | `runnable_ppk` | `runnable_sk` | a pass's head of each pipeline: `RUNNABLE#<queueID>#<pipelineID>`, in the `runnable` index's order; set and removed with the `runnable` keys |
| `limited` | `limited_pk` | `limited_sk` | a concurrency group's queued jobs, those of its steps that don't hold a slot: `LIMITED#<group>`, by `scheduled_at`, upload order and job ID ("Concurrency slot") |
| `runnable_age` | `runnable_pk` | `runnable_at` | the reconciler's starvation check (R16): the oldest runnable job of a queue, whatever its priority, with a `Query` limited to one item |
| `due` | `due_pk` | `next_due` | the reconciler's deadline sweep: `DUE#<0-15>` by a hash of `next_due` (`store.DuePartition`), sorted by `next_due`, never later than the earliest due time across the item's deadlines (ADR 0003) |
| `live_envs` | `live_pk` | `reconciled_at` | the reconciler's environment pass and `ListEnvironments` of live environments: `LIVE#<0-15>`, non-terminal environments by `reconciled_at`, which an environment's creation sets (ADR 0003) |

The `due` and `live_envs` partition keys are sharded 16 ways, like the activity counter, so that no single index partition takes every deadline's or every environment's writes. A sweep queries all 16 and merges.

GSIs are eventually consistent, so no decision that must see its own write reads one. In particular, a build's state is decided from its own items: re-evaluating the step graph reads the build, its graph and each job the graph names strongly from the base table, and writes every job transition it decides with the build's new state in one transaction, conditioned on each version it read (`internal/domain/build`, `Evaluator`).

## Versioning

Every mutable item carries an integer `version`, starting at 1. A transition is one conditional write:

- the condition is `version = :expected AND #state = :from`;
- the write sets the new state and `version = :expected + 1`.

A handler that lost the race gets `ConditionalCheckFailedException`, rereads, and decides again. Events carry the version that produced them (ADR 0003), so a handler can tell a stale event from a current one.

Some items never change, or change only one way, and carry no version:

- receipts, chunk index entries and pipeline uploads are created with `attribute_not_exists(pk)`, so a replay finds the original;
- a credential's revocation sets `revocation` and `revoked_at` under `attribute_not_exists(revocation)`, or over an `outcome` revocation, which leaves a job token accepted for `finish` until its environment's termination replaces it (`docs/security.md`, "Credentials").

Counters (`in_use`, `estimate`, `count`) aren't versioned either. They change by `ADD`, guarded by their own conditions. Every update that moves a capacity or executing counter's `in_use`, or a share's `envs` or `runnable`, also adds one to the item's `writes`, in the tables below as elsewhere: `capacity.Audit` reads the counters before and after recounting the records, and reports a difference only for a counter whose `writes` didn't change, so a write from live traffic between its reads, even one a later write undid, isn't reported as drift.

## Reservation transaction

A scheduling pass reserves capacity for one job attempt in one `TransactWriteItems`. Every action targets a different item. Attribute names that clash with DynamoDB's reserved words (`state`, `limit`, `count`) go through `ExpressionAttributeNames`, written `#state`, `#limit` and `#count`.

| # | Action | Item | Condition | Effect |
|---|---|---|---|---|
| 1 | Update | `CAPACITY#GLOBAL` / `COUNTER` | `attribute_exists(#limit) AND in_use < #limit`, and `vcpu_free >= :vcpu AND memory_free >= :memory` when those limits are set | `in_use + 1`; `vcpu_free - :vcpu` and `memory_free - :memory` when set |
| 2 | Update | `CAPACITY#QUEUE#<queueID>` / `COUNTER` | `attribute_exists(in_use) AND (attribute_not_exists(#limit) OR in_use < #limit)` | `in_use + 1`, `rounds + 1` (ADR 0005, "Fairness") |
| 3 | Update | `CAPACITY#PIPELINE#<pipelineID>` / `COUNTER` | `attribute_exists(in_use) AND (attribute_not_exists(#limit) OR in_use < #limit)` | `in_use + 1` |
| 4 | Update | `JOB#<jobID>` / `JOB` | `#state = :runnable AND version = :v` | `#state = provisioning`, `env_id`, `version = :v + 1`; removes `runnable_pk`, `runnable_ppk`, `runnable_sk` and `runnable_at` |
| 5 | Put | `ENV#<envID>` / `ENV` | `attribute_not_exists(pk)` | `#state = requested`, `version = 1`, the job ID; `holds`, the scopes of items 1 to 3 that the transaction includes; the template's `vcpu` and `memory`; `deadline.acquire_window.epoch` and `.due`, and `deadline.env_lifetime.epoch` and `.due`, for those kinds the deployment configures (ADR 0003); `next_due` and `due_pk`; `live_pk` and `reconciled_at`; `parent_pk = JOB#<jobID>` and `parent_sk = ENV#<envID>` |
| 6 | Update | `SPEND#<yyyy-mm>` / `LEDGER` | `attribute_exists(estimate) AND (attribute_not_exists(#limit) OR estimate < #limit)` | `estimate + <the environment's estimate>` |
| 7 | Put | `SPEND#<yyyy-mm>` / `RESERVATION#<envID>` | `attribute_not_exists(pk)` | the environment's estimate |
| 8 | Update | `SHARE#<queueID>` / `PIPELINE#<pipelineID>` | `attribute_not_exists(since) OR since <= :round`, where `:round` is the queue's `rounds` the pass read, plus one | `envs = if_not_exists(envs, 0) + 1`, `runnable - 1`, `since = :round` (ADR 0005, "Fairness") |
| 9 | Update | `ACTIVITY#<hash(envID) mod 16>` / `COUNTER` | none | `#count + 1` (ADR 0003) |

That is 9 items, far under the 100-item limit, and each is a few hundred bytes, far under 4 MB. At 2 write units per KB per item, a reservation costs about 18 write units.

**Limits.** The global limit is required (R12), so item 1 requires one. The other limits are optional, so their conditions pass when no limit is set. A job with no queue or no pipeline leaves out item 2 or 3, and its environment's `holds` leaves out that scope, so its release does too. A condition is checked before its increment. A limit of 10 allows the 10th reservation, when `in_use` is 9, and refuses the 11th. The spending condition works the same way, so the last reservation under the spending limit can overshoot it by one environment's estimate. R18 says the limit is an estimate, so this is acceptable. vCPU and memory limits are kept as headroom, `vcpu_free` and `memory_free`, because a condition can compare but not add; changing such a limit updates `#limit` and adds the difference to the headroom in one update.

**Rounds.** A reservation a scheduling pass makes is round `:round` of its queue: item 2 adds `rounds + 1`, and item 9 sets `since` under its condition. A reservation made outside a pass counts no round: item 2 leaves out `rounds + 1`, and item 9 leaves out its condition and `since`, keeping `envs + 1` and `runnable - 1`. A job with no pipeline has no share item, and leaves out item 9.

**The ledger.** The month's ledger is created with `estimate = 0` and the organization's spending limit, by a write conditioned on `attribute_not_exists(pk)`, by the first reservation that finds it missing, after which the reservation retries. A change to the organization's spending limit sets the current month's ledger's `limit` in the same transaction, creating the ledger if there is none.

**When a transaction is cancelled.** A failed condition cancels the whole transaction. `CancellationReasons` lists one reason per action, in request order, with `None` for actions that didn't fail ([TransactWriteItems](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_TransactWriteItems.html)). The position names the item. Every action sets `ReturnValuesOnConditionCheckFailure = ALL_OLD`, so a reason also carries the item as stored. An absent item means a missing ledger or counter, which is created and the reservation retried. A present one means the limit was reached:
- A capacity or spending condition leaves the job `runnable` to wait (R14).
- A share condition means a concurrent pass for the queue served the pipeline at a later round; the pass re-reads the round and retries.
- A job condition means another pass or a cancel got there first.
- A `TransactionConflict` is retried with jittered backoff, longer than other transactions' since every reservation and release meets at the global counter: about 2 s of waiting at most. The release transaction retries the same way, and so do the plain writes to the global counter: its initial limit, and the set of waiting queues.

## Release transaction

An environment holds its capacity, spending reservation, activity count and fair share until it ends. ADR 0002 has two ends, `terminated` and `failed`, and both release the same way. A concurrency slot is the job's, not the environment's, and is released after the job's terminal transition ("Concurrency slot" below). Every action targets a different item.

| # | Action | Item | Condition | Effect |
|---|---|---|---|---|
| 1 | Update | `ENV#<envID>` / `ENV` | `#state = :from AND version = :v`, where `:from` is a state ADR 0002 allows to reach the end state | `#state = terminated` or `failed`, `version = :v + 1`, `ended_at = :now`; removes `live_pk` and the due time of every deadline the end disarms |
| 2 | Update | `CAPACITY#GLOBAL` / `COUNTER` | `in_use > 0` | `in_use - 1`; `vcpu_free +` and `memory_free +` the environment's `vcpu` and `memory` when those limits are set |
| 3 | Update | `CAPACITY#QUEUE#<queueID>` / `COUNTER` | `in_use > 0` | `in_use - 1`, when the environment's `holds` names the queue |
| 4 | Update | `CAPACITY#PIPELINE#<pipelineID>` / `COUNTER` | `in_use > 0` | `in_use - 1`, when the environment's `holds` names the pipeline |
| 5 | Update | `SPEND#<yyyy-mm of the reservation>` / `LEDGER` | none | `estimate + (actual cost − reserved estimate)`; a `failed` environment that never launched has an actual cost of 0 |
| 6 | Delete | `SPEND#<yyyy-mm>` / `RESERVATION#<envID>` | `attribute_exists(pk)` | |
| 7 | Update | `SHARE#<queueID>` / `PIPELINE#<pipelineID>` | `envs > 0` | `envs - 1`; `runnable + 1` when the job returns to `runnable` in the same transaction |
| 8 | Update | `ACTIVITY#<hash(envID) mod 16>` / `COUNTER` | `#count > 0` | `#count - 1`, last |

Item 1's condition makes the release happen once: a second attempt finds the environment already ended and is cancelled. The `> 0` guards can then only fail if a counter was corrupted, and the transaction refuses rather than driving the counter negative.

The transaction also ends the environment's job, if the environment still holds it, with an update of `JOB#<jobID>` / `JOB` conditioned on the state and version the release read (ADR 0002):

- a job still `provisioning` returns to `runnable`, and when the environment reached `provisioning`, which a backend reference shows, adds 1 to `unacquired_envs`. When that makes `unacquired_envs` reach 3, the job becomes `lost` instead, with exit status −1 and signal reason `stack_error`;
- a job `acquired` or `running` becomes `lost`, with exit status −1 and no signal reason, and the executing counters of its queue and pipeline drop by 1.

A job that another writer moved first fails that condition, and the release reads the job again and retries.

## Concurrency slot

A job whose step has a `concurrency_group` and a positive `concurrency` takes a slot in its group before it becomes runnable, as `docs/state-machines.md` gives it: `limiting` or `limited` to `runnable` on `slot_acquired`. The policy is `internal/domain/concurrency`; this section is how the table holds it.

A job carries the group, limit and method its step had when it was created (`concurrency_group`, `concurrency_limit`, `concurrency_method`), and a retry copies them with its job's `scheduled_at` and upload order, as Buildkite stores them on each job ("Changing concurrency limits" and "Retries and concurrency groups" in `pages/pipelines/configure/workflows/controlling_concurrency.md`). A group may so hold jobs of different limits, and each is checked against its own.

From its creation until it takes a slot or ends, a job is **queued** in its group: `limited_pk = LIMITED#<group>` and `limited_sk = <scheduled_at>#<n10 upload order>#<jobID>` put it in the `limited` index, in its group's scheduling order, whatever its state. A queued job that is `pending` or `waiting` holds its place in an `ordered` group without being able to take a slot; one `limiting` or `limited` is ready to.

Taking a slot is one transaction:

| # | Action | Item | Condition | Effect |
|---|---|---|---|---|
| 1 | Update | `CONCURRENCY#<group>` / `COUNTER` | `attribute_not_exists(holders) OR size(holders) < :limit`, the job's own limit | `ADD holders {jobID}` and its `by_parent` keys, creating the item on first use |
| 2 | Update | `JOB#<jobID>` / `JOB` | `version = :v`, read `limiting` or `limited` | `#state = runnable`, `version = :v + 1`; sets the `runnable` keys and `runnable_ppk`, arms expiry; removes `limited_pk` and `limited_sk` |
| 3 | Update | `SHARE#<queueID>` / `PIPELINE#<pipelineID>` | none | `runnable = if_not_exists(runnable, 0) + 1` |

The reactor decides which jobs try it (`internal/reactor/handlers`, `Concurrency`). A job of a group entering `limiting` or `limited` **offers** the group's slots: the offer reads the group's holders and the state and version of each job the index lists as queued, strongly consistent, so a job's own move to `limiting` is never read stale, decides with `concurrency.Admit`, runs the transaction for each job admitted, and moves each `limiting` job that wasn't to `limited`. A lost race, to another offer or a cancel, makes the offer read again. The slot condition is atomic, so a group's limit is never exceeded, while the order is decided from a read, so two offers at once may admit in an order a single offer wouldn't.

A slot is held until the job reaches a terminal state, matching Buildkite's active states. The `ReleaseConcurrency` effect is the reactor's, on the stream record of that transition: `DELETE holders {jobID}` on the group, and removing the job's `limited` keys if it was still queued, then an offer of what that freed. Deleting a set element that is absent changes nothing, so a record delivered twice releases once; a counter would count it twice. A release the stream never delivers can't hold a slot for good: every offer reads each holder's job strongly and releases one that has ended or is gone, and the reconciler offers every group's slots, listing the groups through `by_parent` (`parent_pk = CONCURRENCY`, `parent_sk = <group>`, set by the slot transaction). An offer still losing races after three reads fails, so its trigger is retried. A group's holders are one item, so its limit is bounded by the 400 KB item size, some ten thousand job IDs.

A job's `scheduled_at` is its build's creation time, and a job a pipeline upload creates takes the uploading job's, as Buildkite gives such a job the upload job's creation time. Its `created_at` is when its item was written: its build's creation time for a job the build creates, the upload's for one an upload creates, and the retry's for a retry, which keeps its job's `scheduled_at`. The job's expiry counts from `created_at` (ADR 0003, the deadline table).

## Hot keys

A partition takes at most 1,000 write units per second ([partition key design](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/bp-partition-key-design.html)), and each counter is one item in one partition.

- **`CAPACITY#GLOBAL` and the month's `SPEND#<yyyy-mm>` / `LEDGER`.** Every reservation and every release writes both, at 2 write units per transactional write.
  - That caps each at 500 writes per second, or at most about 250 reservation-and-release cycles per second.
  - The real ceiling is lower, because conditional failures and `TransactionConflict` retries also consume capacity, and every reservation contends on these items.
- **A busy queue's or pipeline's counter.** The same load, limited to that queue or pipeline.
- **`ORG#*` lists in `by_parent`.** Written only when an operator changes configuration.

The fallback, which is documented here but not built, is write sharding:

- A counter splits into N shard items, each holding `limit / N`.
- A reservation picks a shard at random and conditions only that shard.
- If that shard refuses, the reservation tries others before waiting.

Sharding trades exactness at the limit for N times the throughput, and needs a rebalance when the limit changes. Build it only when measured reservation rates approach the cap.

## TTL

`expires_at` removes garbage whose removal time doesn't matter:

- idempotency receipts past their replay window;
- log chunks, past the compactor's window (ADR 0008);
- cache entries past their retention and cache uploads past their commit window, which reads already ignore;
- terminal records past retention.

TTL never drives a deadline, because expired items survive "typically within a few days" (ADR 0001). Deadlines are data with timers (ADR 0003).

## Access patterns left out

- **`ListBuilds` across every pipeline.** `by_parent` lists one pipeline's builds, so `ListBuilds` needs `pipeline_slug`. A list across pipelines would merge per-pipeline queries, bounded by the number of pipelines; a global index waits until a client needs one.
- **`ListJobs` across builds, by queue.** `by_parent` lists one build's jobs, so `ListJobs` needs `build_id` and filters that build's jobs by queue and state.
- **`GetLog` by offset into a live log without a cursor.** It is a binary search over sequences with one-item queries, since no key orders chunks by offset. A compacted log is read by offset from its offset table in S3, and a paging client passes the `cursor` (ADR 0008).
