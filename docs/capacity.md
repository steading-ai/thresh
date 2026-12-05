# Capacity

How Thresh decides whether a runnable job may have an environment. [ADR 0005](adr/0005-capacity-and-scheduling.md) records the decisions; this page states what the implementation does with them.

## Spending

An operator may set a monthly spending limit beside the environment limits (R18): `spending_micros` under `global` in the configuration file, in micro-dollars, where absent means no limit and 0 admits no spending at all. `SetSpendingLimit` sets it the same way: an unset `limit_micros` clears it, and 0 stops every new reservation. Thresh estimates what the month's environments cost and stops reserving new ones once the estimate reaches the limit. The figure is an estimate, not a billing guarantee: nothing reads a bill, and the prices are the operator's own.

**What is estimated.** For the current calendar month in UTC, the ledger holds:

- for each environment reserved and not yet ended, its queue's hourly price times its expected duration;
- for each ended environment, its hourly price times its billable life, from its reservation to its end, or nothing if the backend never accepted it.

Each queue's template carries its price, `hourly_price_micros`, and its expected duration, `expected_minutes`, in the configuration file. `config/dev.yaml` sets simulated prices, since the local backend has none. A template with no price costs nothing, and one with no expected duration is estimated at nothing until it ends. `internal/domain/spending` computes the estimate by the formula of ADR 0005, `Estimate`, and reports the month's limit, estimate and headroom with the reservations behind them, `StatusAt`.

**What isn't.** The estimate leaves out:

- everything but environments: storage, requests, transfer and the control plane itself;
- the recent durations of a job's step key, which ADR 0005 prefers to the queue's default once there are 5, since none are recorded yet, so every reservation expects its queue's `expected_minutes`;
- a job's timeout, which is known only once the job is acquired, after its reservation;
- a running environment's revised expectation: the reservation's estimate stands until the environment ends, when its actual cost replaces it.

**How it is enforced.** Every reservation adds its environment's estimate to the month's ledger in the same transaction that takes its capacity counters, on the condition that the estimate is still under the limit (`docs/data-model.md`, "Reservation transaction"). A reservation the condition refuses leaves its job `runnable`, and the scheduling pass ends, since the limit refuses every queue alike. Because the condition is checked before the increment, the last reservation may take the estimate past the limit by one environment's estimate. Every release replaces its environment's estimate with its actual cost in the ledger of the month it was reserved in, so an environment that runs across the turn of a month counts wholly in the month it began. Changing the limit changes the check at once, since the same write sets the current month's ledger, and a new month's ledger starts from zero.

A queue the limit refused waits for an event to schedule it again. An environment ending schedules every waiting queue, and so does a raised limit: a higher one, or none where there was one, which the reactor reads from the organization's configuration item. A lowered limit schedules nothing. The turn of a month doesn't schedule waiting queues yet, so a queue refused at the end of a month while nothing runs waits for its next runnable job.

**What it never does.** Reaching or lowering the limit never terminates, drains or interrupts an environment. Running jobs finish; only new reservations wait.
