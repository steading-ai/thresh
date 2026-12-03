# ADR 0003: Events and deadlines

Status: accepted

## Context

Thresh schedules from events and never polls, and an idle deployment runs no compute (R17, R23). Every handler tolerates at-least-once delivery (R20). Abandoned jobs are found by deadlines and resolved through the retry rules (R21). `docs/architecture.md` decisions 4 and 5 outline the design; this ADR fixes the mechanisms the reactor, the timers, the scheduler and their local emulation implement.

DynamoDB is the system of record (ADR 0001, planned). Every state change Thresh cares about is a write to its table, so the table's stream is the one source of events. Correctness comes from conditional writes and transactions on that table, never from the order or uniqueness of event delivery.

## Reactor

One Lambda function, the reactor, consumes the table's stream through a Lambda event-source mapping.

| Setting | Value | Why |
|---|---|---|
| `StartingPosition` | `TRIM_HORIZON` | `LATEST` skips records written before the mapping is enabled; stream records are kept for 24 hours ([Streams](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Streams.html)), so a new mapping replays at most a day |
| `FunctionResponseTypes` | `ReportBatchItemFailures` | a failed record is retried from that record, not from the start of the batch |
| `BisectBatchOnFunctionError` | true | a record that crashes the function is isolated instead of blocking its shard |
| `MaximumRetryAttempts` | 5 | the default, -1, retries forever ([parameters](https://docs.aws.amazon.com/lambda/latest/dg/services-ddb-params.html)) and one poisoned record would stall its shard until it ages out |
| `MaximumRecordAgeInSeconds` | 3600 | the default, -1, is infinite (same page); an hour-old event is better repaired by the reconciler and deadlines than applied late |
| `DestinationConfig.OnFailure` | an SQS standard queue (the reactor DLQ) | discarded records go to an SQS queue or SNS topic ([with-ddb](https://docs.aws.amazon.com/lambda/latest/dg/with-ddb.html)); a queue keeps them for inspection and replay |
| `ParallelizationFactor` | 10 | the range is 1 to 10, and Lambda keeps order per partition key at any value ([with-ddb](https://docs.aws.amazon.com/lambda/latest/dg/with-ddb.html)); Thresh needs order only per item, so the maximum lets one busy shard's unrelated items proceed side by side |
| `BatchSize` | 100 | up to 10,000 is allowed ([parameters](https://docs.aws.amazon.com/lambda/latest/dg/services-ddb-params.html)); 100 bounds the work a bisected retry repeats |
| `MaximumBatchingWindowInSeconds` | 0 | scheduling latency matters more than invocation count; Lambda already polls each shard 4 times per second ([with-ddb](https://docs.aws.amazon.com/lambda/latest/dg/with-ddb.html)) |

The stream view is `NEW_AND_OLD_IMAGES`. The reactor turns each record into at most one typed domain event by comparing the old and new images:

- **job became runnable**: a job's state entered `runnable`;
- **job terminal**: a job's state entered a terminal state;
- **environment state changed**: an execution environment's state changed;
- **build terminal**: a build's state entered a terminal state;
- **limit changed**: a queue's concurrency or spending limit changed.

A record that maps to no event (a heartbeat timestamp, a receipt) is acknowledged and dropped.

**Idempotency.** Each event carries the entity's ID and the item version that produced it. Every consequence a handler writes is a conditional write or transaction conditioned on that version or on the consequence not yet existing. Handling the same record twice, which the mapping allows, makes the second set of writes fail their conditions, and the handler treats that failure as success.

**Intent before side effects.** A handler never calls outside DynamoDB (a backend's `Provision`, `Terminate`, a credential mint) before recording what it is about to do with a conditional write. The recorded intent carries a deterministic idempotency key, which the backend call reuses. A retried handler finds the intent already recorded and either resumes the call with the same key or finds it already done.

**Failures.** A record that still fails after its retries, or ages past an hour, lands in the reactor DLQ. A CloudWatch alarm fires on the queue's depth, and an operator replays or discards the records. Deadlines and the reconciler repair what a lost event leaves behind for jobs and environments; a lost "job became runnable" event for a queue that sees no other event waits for the operator.

## Scheduling serialization

An event that can change a queue's schedulability (a job became runnable, a job or environment left a queue's capacity, a limit changed) sends "schedule queue Q" to an SQS FIFO queue with `MessageGroupId = Q`. Its `MessageDeduplicationId` is the triggering stream record's `eventID`, so a redelivered record within the five-minute deduplication interval enqueues nothing new. The queue uses high-throughput mode (`DeduplicationScope=messageGroup`, `FifoThroughputLimit=perMessageGroupId`).

The scheduler Lambda consumes that queue. Lambda delivers one message group at a time, in order, and its concurrency on a FIFO queue is capped by the number of message groups ([SQS scaling](https://docs.aws.amazon.com/lambda/latest/dg/services-sqs-scaling.html)), so at most one pass runs per queue and different queues run in parallel. A batch holding several messages for the same queue runs one pass.

FIFO queues allow 300 transactions per second per API action per partition, and high-throughput mode up to 70,000 in us-east-1 ([quotas](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/quotas-messages.html)). One message per schedulability-changing event is far inside either.

**Correctness never depends on this serialization.** A pass reserves capacity and budget with conditional transactions (ADR 0001, planned). Two passes for one queue running at once, which a visibility-timeout expiry can cause, produce at most one successful reservation per unit of capacity; the loser's transaction fails and it moves on. Serialization exists so passes don't waste work contending, and so a queue's jobs are considered in a stable order (R16). A pass with nothing runnable is a cheap no-op, so extra triggers are harmless.

## Timers

The `Timers` port:

```go
type Timers interface {
	Arm(ctx context.Context, kind Kind, entityID string, epoch int64, at time.Time) error
	Disarm(ctx context.Context, kind Kind, entityID string) error
}
```

On firing, a timer delivers `(kind, entityID, epoch)` to the timers Lambda. The handler reads the entity and does nothing if the entity's current epoch for that kind is not `epoch`, or if the entity already left the state the deadline guards. Otherwise it applies the deadline's consequence with a conditional write on that epoch, so a deadline racing a real state change loses cleanly.

The adapter picks the mechanism by distance and kind:

- **SQS `DelaySeconds`**, for deadlines at most 15 minutes away, the maximum delay ([quotas](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/quotas-messages.html)). An SQS delay can't be cancelled; the epoch check replaces cancellation, and `Disarm` is a no-op. Re-arming means bumping the epoch and sending a new message.
- **EventBridge Scheduler one-time `at()` schedules**, for deadlines further away and for kinds that usually end disarmed. The schedule is named `<kind>-<entityID>`, created with `ActionAfterCompletion=DELETE` ([CreateSchedule](https://docs.aws.amazon.com/scheduler/latest/APIReference/API_CreateSchedule.html)), updated on re-arm and deleted by `Disarm`. Scheduler fires with 60-second precision: a schedule for 1:00 fires between 1:00:00 and 1:00:59 ([schedule types](https://docs.aws.amazon.com/scheduler/latest/UserGuide/schedule-types.html)). Throttled invocations are delayed, not dropped ([quotas](https://docs.aws.amazon.com/scheduler/latest/UserGuide/scheduler-quotas.html)).

A deadline of a Scheduler kind that is at most 15 minutes away still uses Scheduler, so `Disarm` keeps working; a deadline of an SQS kind configured beyond 15 minutes uses Scheduler, because SQS can't hold it.

| Deadline | Armed when | Mechanism | Epoch source | Tolerance |
|---|---|---|---|---|
| heartbeat loss | each agent heartbeat or job ping | SQS delay | environment's heartbeat epoch, bumped by each heartbeat | seconds: a lost agent holds a job until it fires |
| acquire window | an environment is provisioned for a job | SQS delay | environment's state version at provisioning | seconds: capacity is reserved until it fires |
| accepted-not-started | the agent accepts a job | SQS delay | job attempt's version at acceptance | seconds: the job looks running while it isn't |
| termination grace | a job enters `canceling` | SQS delay | job attempt's cancel epoch | seconds: an environment keeps running and billing |
| job timeout | a job starts and its step has a timeout | Scheduler | job attempt number | 60 s late is acceptable on a timeout measured in minutes |
| job expiry | a job becomes runnable and the step sets an expiry | Scheduler | job's runnable epoch | 60 s late is acceptable on an expiry measured in minutes or hours |
| build lifetime | a build is created | Scheduler | build version at creation | 60 s late is acceptable on a lifetime measured in hours |

The first four are short, re-armed often and guard live resources, so seconds matter and 60-second precision would be too coarse. The last three are long, usually end disarmed when the work finishes, and tolerate a minute.

## Reconciler

The reconciler compares each non-terminal execution environment's recorded state with its backend's and repairs drift: an environment the backend lost, one that outlived its job, one stuck provisioning.

- An EventBridge rule with `rate(5 minutes)` invokes it.
- One pass reads at most N environments (N is configuration, default 100) from a sparse GSI holding only non-terminal environments, sorted by when each was last reconciled, so the least recently checked go first and every environment is reached within ⌈count / N⌉ passes.
- Repairs go through the same conditional writes and recorded intents as the reactor.

The rule is enabled only while environments exist. A counter item holds the number of non-terminal environments; the transaction that creates an environment increments it, and the transaction that makes one terminal decrements it. The reactor watches the counter item's stream records: 0 to 1 calls `EnableRule`, and 1 to 0 calls `DisableRule`. Both calls are idempotent, and the stream orders records per item, so the reactor sees the counter's transitions in the order they happened. A pass that finds the counter at 0 also disables the rule, so a lost record can't leave it running.

## TTL

DynamoDB TTL deletes expired items "within a few days" ([TTL](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/howitworks-ttl.html)). Thresh uses it only to remove garbage whose exact removal time doesn't matter: expired idempotency receipts, terminal records past retention. No deadline depends on it.

## Rejected alternatives

- **Polling schedulers** (a function on a fixed rate scanning for runnable jobs): it runs while idle, against R17, and trades latency for cost at every rate.
- **A single global scheduler lock**: every queue waits for every other, and a holder that dies holds scheduling until its lease expires, a liveness hazard. Per-queue FIFO groups give the same contention relief without coupling queues.
- **TTL deadlines** (expire an item and react to the deletion): deletions happen within days, not at the deadline.
- **A Step Functions execution per job**: Standard executions cap history at 25,000 events ([quotas](https://docs.aws.amazon.com/step-functions/latest/dg/service-quotas.html)), which a long job's heartbeats would exhaust, and the execution's state would duplicate the table's, with two sources of truth to reconcile.
- **EventBridge Scheduler for every deadline**: its 60-second precision ([schedule types](https://docs.aws.amazon.com/scheduler/latest/UserGuide/schedule-types.html)) is too coarse for heartbeat loss and termination grace, and re-arming a schedule on every heartbeat costs an UpdateSchedule call where an SQS delay costs one send.

## Idle cost

An idle deployment (no builds, no environments) runs no Lambda invocations: the stream mapping finds no records, the FIFO and timer queues are empty, and the reconciler rule is disabled. What still costs money:

- **DynamoDB storage** for the table and its indexes, and point-in-time recovery storage if enabled ([pricing](https://aws.amazon.com/dynamodb/pricing/on-demand/)).
- **SQS receive requests**: Lambda's event-source mappings keep long-polling the scheduler, timer and DLQ queues while they are empty, and those requests are billed as SQS requests ([SQS pricing](https://aws.amazon.com/sqs/pricing/), [SQS scaling](https://docs.aws.amazon.com/lambda/latest/dg/services-sqs-scaling.html)).
- **Stream reads**: the stream mapping polls each shard 4 times per second ([with-ddb](https://docs.aws.amazon.com/lambda/latest/dg/with-ddb.html)); DynamoDB pricing states how Lambda's stream reads are charged ([pricing](https://aws.amazon.com/dynamodb/pricing/on-demand/)).
- **Pending Scheduler schedules** cost nothing until they fire; Scheduler bills per invocation, at $1.00 per million after the free tier ([pricing](https://aws.amazon.com/eventbridge/pricing/)).
- **Logs and alarms**: CloudWatch log storage and the DLQ alarm.

The capacity analysis turns this list into a monthly figure.

## Consequences

- The reactor, scheduler and timers Lambdas share one rule: write intent conditionally, then act, and treat a failed condition on a repeat as success.
- `Timers` has two adapters behind one port, and the local stack emulates both. Shard splits and lineage can't be exercised locally; `docs/local-limitations.md` will record that.
- A record in the reactor DLQ is a gap the operator closes; the alarm is part of the deployment.
