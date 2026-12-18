# ADR 0001: DynamoDB as system of record

Status: accepted

## Context

Thresh keeps the state of builds, steps, jobs, execution environments, agents, credentials, logs, artifacts and capacity. The store has to support the following:

- Reserve capacity atomically across the global, queue and pipeline counters, so concurrent scheduling can't oversubscribe (R11, R12).
- Cost nothing in compute when the deployment is idle (R17).
- Emit an ordered change feed for event-driven handlers that are idempotent by entity version (R20; ADR 0003).
- Run unmodified against a credential-free local emulator (R34).

The Steading wiki's tech-stack page says "PostgreSQL is a commitment", and that "an exception doesn't get through with a written rationale". **This ADR is that exception, and it is Thresh only.** Ivy approved it explicitly on 2026-12-02, for the reason Thresh exists: to use AWS serverless primitives and other cost-effective managed services. Nothing else in Steading follows from it. Workshop's PostgreSQL foundations (pgstore, migrate, River, sqlc) stay as they are and out of Thresh's scope; Thresh imports none of them.

The AWS facts the decision rests on:

| Fact | Source |
|---|---|
| An item is at most 400 KB; a `TransactWriteItems` call is at most 100 unique items and 4 MB, and no two of its actions may target the same item | <https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Constraints.html>, <https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/ServiceQuotas.html> |
| A transactional write costs 2 write request units per KB | <https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Constraints.html> |
| One partition serves at most 1,000 write units and 3,000 read units per second | <https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/bp-partition-key-design.html> |
| An on-demand table defaults to 40,000 read and 40,000 write request units per second, an adjustable quota | <https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/ServiceQuotas.html> |
| A stream record appears exactly once, records for one item are in modification order, records are kept 24 hours, and a write that changes nothing produces no record | <https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Streams.html> |
| TTL deletes expired items "typically within a few days", and they stay readable until then | <https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/howitworks-ttl.html> |
| On demand costs $0.625 per million write request units and $0.125 per million read request units; storage is $0.25 per GB-month after a free 25 GB; stream reads by Lambda triggers are free (us-east-1) | <https://aws.amazon.com/dynamodb/pricing/on-demand/> |

## Decision

DynamoDB, in on-demand mode, is Thresh's system of record. `docs/data-model.md` defines the table, its keys and indexes, the versioning rule and the reservation transaction. `internal/infra/defs` holds the table and index definitions as data, for the Compose stack and later infrastructure code to read. Only `internal/store` calls DynamoDB.

- **One table.** Every item type shares one table, so that one transaction can span any item types and one stream carries every change (ADR 0003).
- **Conditional writes for every transition.** Every mutable item carries an integer `version`. A transition is a conditional write on the expected version and state, so a stale handler loses instead of overwriting.
- **Transactions for atomic reservation.** One `TransactWriteItems` does all of the following at once:
  - increments every applicable capacity counter, each conditioned on its limit;
  - moves the job;
  - creates the environment;
  - records the spending estimate.
- **Streams for events.** The table's stream, with `NEW_AND_OLD_IMAGES`, is the single source of events (ADR 0003).
- **TTL for garbage only.** Never for deadlines, which ADR 0003 keeps as data with timers.

## Consequences

- There are no ad-hoc queries and no joins. Every access pattern is designed up front in `docs/data-model.md`, and a new one means a new key shape or a new GSI.
- Listing goes through GSIs, which are eventually consistent. A read that must see its own write uses the base table.
- A single item takes at most 1,000 write units per second. Items every reservation writes (the global capacity counter and the spending ledger) cap the reservation rate. `docs/data-model.md` names those hot keys and the write-sharding fallback, which is documented and not built.
- An item is at most 400 KB, so large payloads (log bytes, artifacts, a build graph past its item's share) live in S3 and items hold their keys, and a pipeline definition is spread over one item per step, each bounded at submission.
- DynamoDB Local never raises `TransactionConflictException`. ExtendDB, the local stand-in (ADR 0007), raises it only while another transaction holds the item. Conflict paths are therefore under-exercised locally, and `docs/local-limitations.md` records that.
- A failed or terminated environment releases its capacity, spending reservation and activity count in one transaction (`docs/data-model.md`, "Release transaction").
- Idle cost is storage plus nothing else: no instances, no VPC, no endpoints.

## Alternatives rejected

- **Aurora Serverless v2.**
  - It can auto-pause at 0 ACUs, but resuming takes about 15 seconds, and the cluster usually sits in a VPC ([auto-pause](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/aurora-serverless-v2-auto-pause.html)).
  - A Lambda in that VPC reaches the other AWS services without a NAT gateway only through interface endpoints. Those cost about $7.30 per AZ per month each ([PrivateLink pricing](https://aws.amazon.com/privatelink/pricing/)), which is idle cost R17 forbids.
  - It has no change feed that drives Lambda.
- **Aurora DSQL.**
  - It scales to zero and needs no VPC, but it has no triggers, and whether it has `LISTEN`/`NOTIFY` is unverified.
  - Its change data capture targets Kinesis, at least once and unordered ([CDC streams](https://docs.aws.amazon.com/aurora-dsql/latest/userguide/cdc-streams.html)).
  - Concurrency control is optimistic, so callers retry SQLSTATE `40001`, and a write transaction is capped at 3,000 rows.
  - There is no local emulator, which R34 needs.
- **PostgreSQL in Compose only.** A second store for local runs is a local-only implementation, which `docs/architecture.md` decision 10 and R34 forbid: local runs would pass tests the deployed store fails.
