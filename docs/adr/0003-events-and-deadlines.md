# ADR 0003: Events and deadlines

Status: accepted

## Context

Thresh schedules from events and never polls, and an idle deployment runs no compute (R17, R23). Every handler tolerates at-least-once delivery (R20). Abandoned jobs are found by deadlines and resolved through the retry rules (R21). `docs/architecture.md` decisions 4 and 5 outline the design; this ADR fixes the mechanisms the reactor, the timers, the scheduler and their local emulation implement.

DynamoDB is the system of record ([ADR 0001](0001-dynamodb-system-of-record.md)). Every state change Thresh cares about is a write to its table, so the table's stream is the one source of events. Correctness comes from conditional writes and transactions on that table, never from the order or uniqueness of event delivery. The same holds for deadlines: a deadline is an attribute on the item it guards, and timers are only the fast way to notice that it is due.

## Reactor

One Lambda function, the reactor, consumes the table's stream through a Lambda event-source mapping.

| Setting | Value | Why |
|---|---|---|
| `StartingPosition` | `TRIM_HORIZON` | `LATEST` skips records written before the mapping is enabled; stream records are kept for 24 hours ([Streams](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Streams.html)), so a new mapping replays at most a day |
| `FunctionResponseTypes` | `ReportBatchItemFailures` | a failed record is retried from that record, not from the start of the batch |
| `BisectBatchOnFunctionError` | true | a record that crashes the function is isolated instead of blocking its shard |
| `MaximumRetryAttempts` | 5 | the default, -1, retries forever ([parameters](https://docs.aws.amazon.com/lambda/latest/dg/services-ddb-params.html)), and one poisoned record would stall its shard for the 24 hours its records live |
| `MaximumRecordAgeInSeconds` | -1 (no limit) | records still expire with the stream after 24 hours; a shorter limit would discard every record during a Lambda outage longer than the limit |
| `DestinationConfig.OnFailure` | an SQS standard queue (the stream recovery queue) | for a stream, the destination receives the discarded batch's shard and sequence-number range, not the records, which must be read back from the stream before they expire ([stream errors](https://docs.aws.amazon.com/lambda/latest/dg/services-dynamodb-errors.html)) |
| `ParallelizationFactor` | 10 | the range is 1 to 10, and Lambda keeps order per partition key at any value ([with-ddb](https://docs.aws.amazon.com/lambda/latest/dg/with-ddb.html)); Thresh needs order only per item, so the maximum lets one busy shard's unrelated items proceed side by side |
| `BatchSize` | 100 | up to 10,000 is allowed ([parameters](https://docs.aws.amazon.com/lambda/latest/dg/services-ddb-params.html)); 100 bounds the work a bisected retry repeats |
| `MaximumBatchingWindowInSeconds` | 0 | scheduling latency matters more than invocation count; Lambda already polls each shard 4 times per second ([with-ddb](https://docs.aws.amazon.com/lambda/latest/dg/with-ddb.html)) |

The stream view is `NEW_AND_OLD_IMAGES`. The reactor turns each record into typed domain events by comparing the old and new images:

- **job became runnable**: a job's state entered `runnable`;
- **job terminal**: a job's state entered a terminal state;
- **environment state changed**: an execution environment's state changed;
- **build terminal**: a build's state entered a terminal state;
- **limit changed**: a queue's concurrency or spending limit changed;
- **deadline changed**: a deadline's epoch changed (see [Timers](#timers));
- **activity changed**: an activity counter shard changed (see [Reconciler](#reconciler)).

A record that maps to no event (a receipt, a log offset) is acknowledged and dropped.

**Reactor deadline.** Handle starts no record within 5 seconds of the invocation's deadline: it reports that record and every later one as failed, so the mapping delivers them again, rather than run out of time part way, which would make Lambda retry the whole batch. The event-log writer does the same for its message groups.

**Idempotency.** Each event carries the entity's ID and the item version that produced it. Every consequence a handler writes is a conditional write or transaction conditioned on that version or on the consequence not yet existing. Handling the same record twice, which the mapping allows, makes the second set of writes fail their conditions, and the handler treats that failure as success.

**Intent before side effects.** A handler never calls outside DynamoDB (a backend's `Provision`, `Terminate`, a credential mint) before recording what it is about to do with a conditional write. The recorded intent carries a deterministic idempotency key, which the backend call reuses. A retried handler finds the intent already recorded and either resumes the call with the same key or finds it already done.

**Stream recovery.** A batch that still fails after its retries lands in the stream recovery queue as a shard and sequence-number range, and a CloudWatch alarm fires on the queue's depth. An operator replays a range with `threshctl stream replay` (`docs/deployment.md`, "Recovering discarded stream batches"): it reads the range back from the stream and re-runs the reactor's handlers on each record, which are idempotent, so the consequences a transient failure skipped (dependents becoming runnable, a build becoming terminal) are applied late rather than lost. A range nobody replays before the stream drops it after 24 hours is lost to everything except the reconciler's sweep.

Nothing reads the recovery queue on its own, and that is a gap. The design that closes it is a recovery Lambda that replays each range as it arrives and, for a record whose handler still fails, does the coarse repairs that restore liveness: it enqueues a scheduling pass for every queue the records touch, re-arms every deadline the records carry from the item's current state, and enqueues an activity check. No such Lambda exists, and `threshctl stream replay` does none of those repairs.

## Event history

`WatchEvents` follows a build's or a pipeline's changes and resumes from a cursor (R33). The stream keeps a record for only 24 hours ([streams](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Streams.html)), and a shard's records are ordered only within the shard, so the stream can't be the history a cursor points into. The reactor publishes each change, and one writer per pipeline appends it to a log.

- **One log per pipeline.** Every change that creates a build or a job, or moves its state, becomes an event in its pipeline's log: `EVENTS#<pipelineID>` / `EVENT#<n10 sequence>`, holding the subject's ID, state and version after the change, and when the change was written, to the second, from the stream record (`docs/data-model.md`). A build or job outside a pipeline has no log.
- **Numbered without gaps.** The log's counter, `EVENTS#<pipelineID>` / `LAST`, is moved from the last sequence the writer read to the last of the events it writes, in the transaction that writes them, so event n commits only after event n − 1. A strongly consistent read that sees event n sees every event before it, which is what lets a reader resume after n without missing one. A writer that finds the counter moved reads it again and retries, up to three tries; a batch that still fails is delivered again by its queue.
- **One writer per pipeline.** Every job of a pipeline moving the one counter at once made writers retry until they gave up, so the reactor doesn't append. For each change it sends the event to the SQS FIFO queue `thresh-events.fifo`, with `MessageGroupId` the pipeline's ID, `MessageDeduplicationId` the hex SHA-256 of the change's `<kind>#<subjectID>#<version>`, and the event as JSON. A second event-source mapping on the reactor consumes the queue, 10 messages a batch, with `ReportBatchItemFailures` and a `MaximumConcurrency` of 5, so the writers leave most of the reactor's reserved concurrency to its stream mapping (`docs/capacity.md`, "Bottlenecks"). Lambda invokes the function with one batch of a message group at a time ([SQS scaling](https://docs.aws.amazon.com/lambda/latest/dg/services-sqs-scaling.html)), so each pipeline has one writer, which appends a batch's events of the pipeline in one transaction. The counter's condition stays: two writers, after a message's visibility timeout ran out under a writer still running, can't leave a gap or a repeat, and correctness never depends on the serialization. A group whose append fails is reported whole, so its messages come again in order; after 10 receives a message goes to `thresh-events-dlq.fifo`.
- **Each change once, in order.** `EVENTS#<pipelineID>` / `SUBJECT#<kind>#<subjectID>` holds the latest version the log holds an event for, for each build and job. The writer reads them, consistently, and appends an event only above its subject's version; the transaction writes each subject's item on the condition that it doesn't exist or holds a lower version than the first of the subject's events. A change published twice is dropped, and so is an event that arrives after a newer one of its subject, which is logged, so a subject's events in the log ascend by version.
- **Decoupling.** A failed publish is reported, so its stream record is delivered again, but it doesn't hold back the item's later records or the record's other handlers. Those don't wait on the log. The cost is completeness: if an older version's publish fails and a newer version of its subject is logged first, the older event is dropped when it arrives, so in that case WatchEvents is not a complete history of the subject's changes and never shows that one (R33). The writer logs each drop as a warning, `stale event dropped`; no metric counts it.
- **Kept seven days.** Events and subjects' items carry `expires_at` seven days on. A cursor whose next event has expired is refused with `out_of_range`, since resuming from it would skip events. A read that finds nothing after a cursor reads the counter, which never expires, to tell a cursor at the end of the log from one whose every later event has expired. An empty cursor starts from the oldest event kept.
- **Reading.** A cursor names the pipeline and the sequence. A pipeline watch reads its log; a build watch reads its build's pipeline's log and keeps the build's events, so the two share one cursor form. A watch reads strongly consistent, at most 100 events a query, and when it has read everything it waits one second before reading again, the interval at which a log tail polls (ADR 0008, "Read and tail"). It sends a heartbeat carrying its cursor and ends with its cursor within the limits ADR 0006 sets. A watch names a build or a pipeline: following every pipeline at once would need one log for the whole organization, whose counter every change would contend for.
- **Cost.** A transaction write costs two write units an item ([pricing](https://aws.amazon.com/dynamodb/pricing/on-demand/)), so a change costs its event and its subject's item, and its share of the counter's: about 4.2 write units in a batch of 10 changes of different subjects, and 6 alone. The writer reads two keys an event consistently, its subject's item and the legacy key, and the counter once a batch. SQS FIFO requests, at $0.50 a million, add about $0.60–1.50 a million changes: a send each, and a share of the receive and delete a batch takes, about 1.2 requests a change in full batches of 10 and 3 alone ([SQS pricing](https://aws.amazon.com/sqs/pricing/)). A watch open all month polls about 2.6 million times, a query and a counter read each, about $0.65 of reads when nothing happens.

The writer serializes a pipeline's changes, one batch at a time. If a transaction of 21 small items took 42 ms, an unmeasured estimate, that would be about 238 events a second per pipeline; the `load` label is where it would be measured. Past the writer's rate, events arrive late and nothing fails. The events DLQ fills only when appends keep failing, or a message can't be read; until a failing message reaches it, after 10 receives of 180 s, its pipeline's later events wait behind it, about 30 minutes. An alarm on its depth belongs to the deployment's Terraform, which has none yet.

Rejected:

- **Ordering by the record's time.** Clocks and the reactor's own delays let a change written later carry an earlier time, so a reader past that time would never see it.
- **A global secondary index by build.** An index is eventually consistent, and its items can appear out of order, so a reader could pass an event that appears later.
- **A log per build.** A pipeline watch would have to discover each new build and keep a cursor for every one, and a large build's jobs would still contend for its counter.
- **Stream sequence numbers as positions.** They are ordered only within a shard, so they can't order a pipeline whose items span shards.
- **Batching in the reactor.** Every concurrent reactor invocation, up to 10 a stream shard, would still write the same counter, so writers would still contend.
- **Reserving a range of sequences atomically, with tombstones for those never written.** A reader would have to wait out or skip a reserved but unwritten sequence, which breaks the gap check that detects expiry.

## Scheduling serialization

An event that can change a queue's schedulability (a job became runnable, a job or environment left a queue's capacity, a limit changed) sends "schedule queue Q" to an SQS FIFO queue with `MessageGroupId = Q`. Its `MessageDeduplicationId` is a SHA-256 digest of the triggering stream record's key and sequence number and of Q, which fits SQS's 128-character limit and gives each queue a record fans out to its own ID, so a record redelivered within the five-minute deduplication interval ([deduplication](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/using-messagededuplicationid-property.html)) enqueues nothing new; one redelivered later enqueues a duplicate pass, which is harmless. The queue uses high-throughput mode (`DeduplicationScope=messageGroup`, `FifoThroughputLimit=perMessageGroupId`).

The scheduler Lambda consumes that queue. Lambda delivers one message group at a time, in order, and its concurrency on a FIFO queue is capped by the number of message groups ([SQS scaling](https://docs.aws.amazon.com/lambda/latest/dg/services-sqs-scaling.html)), so at most one pass runs per queue and different queues run in parallel. A batch holding several messages for the same queue runs one pass.

FIFO queues allow 300 transactions per second per API action per partition, and high-throughput mode up to 70,000 in us-east-1 ([quotas](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/quotas-messages.html)). One message per schedulability-changing event is far inside either.

A message that keeps failing would block its whole group, because FIFO preserves order. The mapping reports batch item failures, the queue's redrive policy moves a message to a FIFO DLQ after 5 receives, and the visibility timeout is at least six times the function's timeout, as Lambda recommends ([SQS configuration](https://docs.aws.amazon.com/lambda/latest/dg/services-sqs-configure.html)). The scheduler Lambda also reads that DLQ: it re-enqueues activity checks (below) with a fresh deduplication ID, because a lost check could leave the reconciler disabled with nothing left to enable it, and drops scheduling messages, logging each. Dropping one loses nothing a later pass doesn't redo: the next event for that queue enqueues a fresh pass, and the reconciler's sweep enqueues one for any queue whose oldest runnable job has waited too long (R16).

**Correctness never depends on this serialization.** A pass reserves capacity and budget with conditional transactions (`docs/data-model.md`, "Reservation transaction"). Two passes for one queue running at once, which a visibility-timeout expiry can cause, produce at most one successful reservation per unit of capacity; the loser's transaction fails and it moves on. Serialization exists so passes don't waste work contending, and so a queue's jobs are considered in a stable order (R16). A pass with nothing runnable is a cheap no-op, so extra triggers are harmless.

## Timers

**Deadlines are data.** Each guarded item holds, for each deadline kind that applies to it, a dedicated epoch and due time: `deadline.<kind>.epoch` and `deadline.<kind>.due`. Only two transitions touch them. The transition that starts the guarded state increments the epoch and sets the due time, in the same conditional write as the state change. The transition that leaves the guarded state increments the epoch and clears the due time. No other write changes them, so a heartbeat, a log append or a reconciler bookkeeping write never invalidates an unrelated deadline. The item also holds `next_due`, which a sparse GSI indexes for the reconciler's sweep. It is never later than the earliest of the item's due times, except that a write which can't see a deadline already overdue may set it as late as the write's own time. A write that knows every due time the item keeps sets it to the earliest; one that arms a deadline while another of unknown due time may stay armed sets it to the earlier of the write's own time and what it arms, which the sweep corrects.

**The reactor arms timers.** When the reactor sees a deadline's epoch change with a due time set, it calls `Arm(kind, entityID, epoch, due)`; when it sees the due time cleared, it calls `Disarm(kind, entityID)`. Because arming follows the stream record rather than the request that wrote it, a crash between the state change and the arm can't lose the deadline: the record is retried until the arm succeeds, and a duplicate arm is harmless.

The `Timers` port:

```go
type Timers interface {
	Arm(ctx context.Context, kind Kind, entityID string, epoch int64, at time.Time) error
	Disarm(ctx context.Context, kind Kind, entityID string) error
}
```

On firing, a timer delivers `(kind, entityID, epoch)` to the timers Lambda. The handler reads the item and does nothing if `deadline.<kind>.epoch` is no longer `epoch`. Otherwise it applies the deadline's consequence in a conditional write on that epoch, which also clears the due time, so a deadline racing a real transition loses cleanly to it or wins and makes the transition's own condition fail.

The adapter picks the mechanism by distance and kind:

- **SQS `DelaySeconds`** on a standard queue (FIFO queues support only a queue-wide delay), for deadlines at most 15 minutes away, the maximum delay ([quotas](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/quotas-messages.html)). An SQS delay can't be cancelled; the epoch check replaces cancellation, and `Disarm` is a no-op.
- **EventBridge Scheduler one-time `at()` schedules**, for deadlines further away and for kinds that usually end disarmed. The schedule is named `<kind>-<entityID>`; schedule names are 1 to 64 characters from `[0-9a-zA-Z-_.]` ([CreateSchedule](https://docs.aws.amazon.com/scheduler/latest/APIReference/API_CreateSchedule.html)), so entity IDs are ULIDs and kind names are short enough to fit. `Arm` creates the schedule with `ActionAfterCompletion=DELETE` and, on `ConflictException`, updates it; `Disarm` deletes it and treats "not found" as success. Scheduler fires with 60-second precision: a schedule for 1:00 fires between 1:00:00 and 1:00:59 ([schedule types](https://docs.aws.amazon.com/scheduler/latest/UserGuide/schedule-types.html)). Throttled invocations are delayed, not dropped ([quotas](https://docs.aws.amazon.com/scheduler/latest/UserGuide/scheduler-quotas.html)). Every schedule Thresh keeps is in the deployment's own schedule group, `THRESH_SCHEDULE_GROUP` (`docs/deployment.md`, "Schedule groups"), since a schedule's name is unique only within its group and deployments may share an account and Region.

A deadline of a Scheduler kind that is at most 15 minutes away still uses Scheduler, so `Disarm` keeps working; a deadline of an SQS kind configured beyond 15 minutes uses Scheduler, because SQS can't hold it.

| Deadline | Armed by | Mechanism | Epoch source | Tolerance |
|---|---|---|---|---|
| heartbeat loss | each agent heartbeat or job ping | SQS delay | the environment's `deadline.heartbeat_loss.epoch`, bumped by each heartbeat and on entering `draining`, which disarms it | seconds: a lost agent holds a job until it fires |
| acquire window | an environment requested for a job | SQS delay | the environment's `deadline.acquire_window.epoch`, bumped at `requested` and at acquire | seconds: capacity is reserved until it fires |
| accepted-not-started | the agent accepting a job | SQS delay | the job's `deadline.accepted_not_started.epoch`, bumped at accept and at start | seconds: the job looks running while it isn't |
| termination grace | a job entering `canceling` or `timing_out` | SQS delay | the job's `deadline.termination_grace.epoch`, bumped on entering either state and at finish | seconds: an environment keeps running and billing |
| teardown grace | an environment entering `draining` | SQS delay | the environment's `deadline.teardown_grace.epoch`, bumped on entering `draining` and at `terminated` | seconds: the environment keeps running and billing until `Terminate` |
| job timeout | a job starting, when its step, its pipeline or the operator gives it a timeout | Scheduler | the job's `deadline.job_timeout.epoch`, bumped at start, when its timeout changes, and at its end | 60 s late is acceptable on a timeout measured in minutes |
| job expiry | a job first becoming runnable, due the deployment's expiry, 30 days unless set shorter, after the job attempt's `created_at` (ADR 0005, `docs/data-model.md`) | Scheduler | the job's `deadline.job_expiry.epoch`, bumped when the job becomes runnable, a return to runnable included, and at acquire; a return to runnable arms it again at the same due time | 60 s late is acceptable on an expiry measured in minutes or hours |
| environment lifetime | an environment being requested | Scheduler | the environment's `deadline.env_lifetime.epoch`, bumped at `requested` and at `terminated` | 60 s late is acceptable on a lifetime of the job timeout plus grace |
| build lifetime | a build being created, due the deployment's lifetime after the build's `created_at` | Scheduler | the build's `deadline.build_lifetime.epoch`, bumped at creation, at the terminal state, and when a retry by hand reopens a `passed` or `failed` build, which arms it again at the same due time (Buildkite's pages describe reopening a build when its failed job is retried; Thresh reopens a `passed` one too, for a job its step's `permit_on_passed` lets a person retry); a retry past that time is refused, as Buildkite refuses one past a build's maximum lifetime | 60 s late is acceptable on a lifetime measured in hours |

Each kind's duration is operator configuration. The kinds that detect abandoned work and stuck environments are armed by default, so a deployment configured with none of them still finds them (R21): heartbeat loss after 180 seconds, three of the agent's default 60-second heartbeat intervals; the acquire window after 600 seconds, the acquisition token's default lifetime; accepted-not-started after 120 seconds; teardown grace after 300 seconds; and termination grace after 60 seconds, longer than the agent takes to stop a job and upload its log. The others are armed only when configured.

The SQS kinds are short, re-armed often and guard live resources, so seconds matter and 60-second precision would be too coarse. The Scheduler kinds are long, usually end disarmed when the work finishes, and tolerate a minute. ADR 0002 defines the states these deadlines guard.

Heartbeat loss is the busiest deadline: each heartbeat is a write, a stream record the reactor handles in a batch, and one SQS send. That is the price of a timer that fires seconds after the last heartbeat instead of up to a loss window later.

## Pipeline schedules

A pipeline schedule builds its pipeline on a cronline, as Buildkite's scheduled builds do (<https://buildkite.com/docs/pipelines/configure/workflows/scheduled-builds>). Its record, `SCHEDULE#<pipelineID>` / `ID#<scheduleID>` (`docs/data-model.md`), is the source of truth; an EventBridge Scheduler recurring schedule, `pipeline-schedule-<scheduleID>` in the deployment's schedule group, sends `{"kind":"pipeline_schedule","entity":"<pipelineID>/<scheduleID>","epoch":<n>}` to the timers queue at each firing. Disabling a schedule disables its Scheduler schedule.

**The cronline is crontab's, translated.** The API takes five crontab fields or a macro, then an optional IANA time zone. Scheduler's `cron()` has six fields, numbers weekdays from Sunday as 1, needs `?` in the day field it ignores, and takes no step in the day of the week ([schedule types](https://docs.aws.amazon.com/scheduler/latest/UserGuide/schedule-types.html#cron-based)). So `internal/domain/schedule` expands each field to its values and writes them as lists, the weekdays by name, with `?` for the day field the cronline leaves as `*`. A cronline restricting both day fields is refused, since crontab fires on either and Scheduler can't say so, as is one whose lists pass Scheduler's 256 characters. The zone goes to `ScheduleExpressionTimezone`.

**The Scheduler schedule is written first and deleted first, and restored when the record's write fails.** Create and update put the Scheduler schedule, then write the record with the call's receipt, at the next epoch; delete removes the Scheduler schedule, then the record. When the record's write fails, because another write changed it first, a delete raced the update, or the table refused, the service puts the Scheduler schedule back as the record then stands, or deletes it when there is no record. So two racing updates, an update racing a delete, and a create whose record isn't written all end with the Scheduler schedule matching the record. Only a restore that fails as well leaves them apart: a Scheduler schedule whose timers carry an epoch the record doesn't, which firing drops, until the schedule's next write. An update that changes nothing writes nothing, so it doesn't drop the timers in flight. A pipeline with schedules refuses its delete.

**One build per firing.** A timer may be delivered more than once (R20), and Scheduler may retry a firing. The timers handler drops a timer whose epoch isn't the record's. Otherwise the firing is the latest minute at or before the message's SQS `SentTimestamp` that the cronline names. Every delivery of one message shares that timestamp, and Scheduler sends within the minute of the firing. The handler submits the build with an idempotency receipt keyed by the schedule and that minute, committed in the build's transaction, so a second delivery finds the receipt and builds nothing. The build is of the schedule's branch, its pipeline's default unless set, at `HEAD`, with `BUILDKITE_SOURCE=schedule` and source `schedule`. A pipeline that refuses the build, for steps Thresh doesn't run or YAML that doesn't parse, refuses it at every delivery, so the handler logs it and asks for no retry.

Scheduler skips a time a daylight-saving change removes and runs a repeated time once, at its second instant ([schedule types](https://docs.aws.amazon.com/scheduler/latest/UserGuide/schedule-types.html), "Daylight savings time"). The domain agrees: it builds each day's times from the zone's wall clock, skips one the zone skips, and names a repeated one by its later instant, which is what `next_build_at` shows and the firing a timer sent then belongs to. A missed firing isn't caught up.

## Reconciler

The reconciler is the backstop for everything the event path can miss. Each pass:

- compares up to N non-terminal execution environments (N is configuration, default 100) with their backends and repairs drift: an environment the backend lost, one that outlived its job, one stuck provisioning. A sparse GSI holds only non-terminal environments, sorted by when each was last reconciled, so every environment is reached within ⌈count / N⌉ passes;
- fires every deadline whose due time is still set and more than its tolerance in the past, found through `next_due`, by the same handler a timer invokes. The sweep reads the current epoch, so safety comes from the handler's conditional write on that epoch, which loses to any transition racing it. Firing clears the due time; the sweep then sets `next_due` to the earliest due time still to come, so the index lists the item again only then. This repairs a timer that was never armed;
- enqueues a scheduling pass for every queue whose oldest runnable job has waited longer than a configured bound (R16).
- offers every concurrency group's slots, a page of groups at a time, which releases a slot held by a job that ended without the reactor's release reaching it and admits the jobs waiting behind it (`docs/data-model.md`, "Concurrency slot").
- deletes the acquisition tokens of environments that have ended, which a withdrawal Parameter Store throttled, or a record that went to the stream recovery queue, left in `/thresh/env/` (`provision.TokenSweep`). DeleteParameter and DeleteParameters share a rate of 3 a second for the account and Region (<https://docs.aws.amazon.com/general/latest/gr/ssm.html>), which every deployment in the account and the reactor's own withdrawals use, so a withdrawal the reactor finds throttled is left to the sweep rather than retried by the stream. The sweep lists the tokens with `GetParametersByPath`, ten a page, deletes those of ended environments with one `DeleteParameters` call a page, at most two calls a second, and retries a throttled call after a wait that doubles. Its rate is kept per process, so concurrent passes can exceed it and lean on that retry. A failure of the sweep is logged and left for the next pass rather than failing the pass, which the timers queue would deliver again with nothing to stop it. Parameter names aren't per deployment, so it deletes only the tokens of environments its own table holds in a terminal state, never one it doesn't know, which may be another deployment's.

Repairs go through the same conditional writes and recorded intents as the reactor. An EventBridge Scheduler schedule with `rate(5 minutes)`, named `thresh-reconciler` in the deployment's schedule group, which keeps it apart from another deployment's of the same name, sends the reconciler's message to the timers queue, and the timers Lambda runs a pass. Scheduler is already the timers' mechanism, so the reconciler needs no second one.

**The schedule exists only while there is work.** Work is any non-terminal build or non-terminal environment. Activity is counted in 16 counter shards; the transaction that creates a build or environment increments the shard chosen by a hash of its ID, and the transaction that makes it terminal decrements the same shard. Sharding spreads the writes, so the counter doesn't serialize unrelated queues on one item. Two transactions that hash to the same shard can still conflict; every transaction that writes a shard retries `TransactionConflict` with jittered backoff.

Setting the schedule is level-based and serialized. The reactor turns each counter-shard record into an "activity check" message on the scheduling FIFO queue, in the message group `_activity`, with a deduplication ID derived from the triggering record, as for scheduling messages. Queue IDs are ULIDs, so no queue's group can be named `_activity`. The check reads all 16 shards with a strongly consistent read and arms the reconciler if their sum is positive or disarms it if it is zero. Both are idempotent: arming creates the schedule, or leaves the one there unchanged, so a check repeated mid-interval doesn't delay the next pass, and disarming deletes it and treats "not found" as success. A check reacts to the counter's state at the time it runs, never to the record that triggered it, so a change that lands after one check's read always produces a later check in the same group, which sees it. The reconciler doesn't disarm itself; it enqueues an activity check like any other writer.

A check that disarms the reconciler also arms one final pass, a one-time Scheduler deadline of kind `reconcile` a reconciler interval later, so what the last work left that only a pass repairs, such as the tokens of the last environments to end, doesn't wait for the next work. A one-time schedule armed again replaces itself, so however many checks find no work, one final pass runs.

## TTL

DynamoDB TTL deletes expired items "within a few days" ([TTL](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/howitworks-ttl.html)). Thresh uses it only to remove garbage whose exact removal time doesn't matter: expired idempotency receipts, terminal records past retention. No deadline depends on it.

## Rejected alternatives

- **Polling schedulers** (a function on a fixed rate scanning for runnable jobs): it runs while idle, against R17, and trades latency for cost at every rate. The reconciler sweeps only while there is work, and only as a backstop.
- **A single global scheduler lock**: every queue waits for every other, and a holder that dies holds scheduling until its lease expires, a liveness hazard. Per-queue FIFO groups give the same contention relief without coupling queues.
- **Arming timers from the request that changes state**: a crash between the write and the arm loses the deadline, and nothing would retry it. The stream retries; the request doesn't.
- **TTL deadlines** (expire an item and react to the deletion): deletions happen within days, not at the deadline.
- **A Step Functions execution per job**: Standard executions cap history at 25,000 events ([quotas](https://docs.aws.amazon.com/step-functions/latest/dg/service-quotas.html)), which a long job's heartbeats would exhaust, and the execution's state would duplicate the table's, with two sources of truth to reconcile.
- **EventBridge Scheduler for every deadline**: its 60-second precision ([schedule types](https://docs.aws.amazon.com/scheduler/latest/UserGuide/schedule-types.html)) is too coarse for heartbeat loss and termination grace, and re-arming a schedule on every heartbeat costs an UpdateSchedule call where an SQS delay costs one send.

## Idle cost

An idle deployment (no non-terminal builds or environments) runs no Lambda invocations: the stream mapping finds no records, the queues are empty, and the reconciler schedule doesn't exist. What still costs money:

- **DynamoDB storage** for the table and its indexes, and point-in-time recovery storage if enabled ([pricing](https://aws.amazon.com/dynamodb/pricing/on-demand/)).
- **SQS receive requests**: Lambda's event-source mappings keep long-polling the scheduling, timer and stream recovery queues while they are empty, and those requests are billed as SQS requests ([SQS pricing](https://aws.amazon.com/sqs/pricing/), [SQS scaling](https://docs.aws.amazon.com/lambda/latest/dg/services-sqs-scaling.html)).
- **Pending Scheduler schedules** cost nothing until they fire; Scheduler bills per invocation, at $1.00 per million after the free tier ([pricing](https://aws.amazon.com/eventbridge/pricing/)).
- **Logs and alarms**: CloudWatch log storage and the recovery-queue and DLQ alarms.

Stream polling costs nothing: Lambda polls each shard 4 times per second ([with-ddb](https://docs.aws.amazon.com/lambda/latest/dg/with-ddb.html)), and DynamoDB doesn't charge for the `GetRecords` calls Lambda triggers make ([pricing](https://aws.amazon.com/dynamodb/pricing/on-demand/)). The capacity analysis turns this list into a monthly figure.

## Consequences

- The reactor, scheduler, timers and reconciler share one rule: write state and intent conditionally, then act, and treat a failed condition on a repeat as success.
- Deadline attributes and `next_due` are part of the item schema `docs/data-model.md` defines, and only the guarded transitions write them.
- `Timers` has two adapters behind one port, and the local stack emulates both. Shard splits and lineage can't be exercised locally; `docs/local-limitations.md` will record that.
- A stream range nobody replays within 24 hours is repaired only by the reconciler's sweep; the recovery-queue alarm is part of the deployment.
