# Load tests

The load suite in `test/load` pushes hundreds of environments through Thresh on one machine and checks its invariants as it goes (R36). Its environments are synthetic agents in the load driver (`cmd/thresh-load`, `internal/exec/synthetic`): goroutines that speak the real agent protocol to the edge through the gateway shim and run no job process. The suite proves invariants and records measurements; it sets no performance target for AWS.

## Running it

```bash
mise run test:load
```

The suite starts its own offline stack, with the edge, api, reactor, timers, compactor and synthetic profiles, seeds `test/load/testdata/config.yaml` (a global limit of 200 environments over three synthetic queues, and six pipelines), runs the four scenarios one after another, writes `docs/load/report.md`, and removes the stack. It takes about 30 minutes and needs the downloads `mise run fetch` keeps; it reaches no network. Load specs carry the `load` label, so the `unit` run that `hk` makes leaves them out. The fault proxy (`test/faultproxy`) is every synthetic agent's edge, in front of the gateway shim, with no rules except in the chaos scenario.

## Scenarios

| Scenario | What it submits | What it shows |
|---|---|---|
| Saturation | 600 jobs across 6 pipelines and 3 queues, at priorities 0 to 2 | no counter exceeds its limit; every job passes, with its log whole |
| Burst and drain | 400 jobs at once, then none | the stack returns to no environment, and the streams shim, the timers shim and the scheduler invoke nothing for 60 seconds (R17) |
| Chaos | 250 jobs: 10% crash after start on their first attempt, 5% stall their heartbeats, 5% finish twice, behind an edge answering 2% of requests 503 | a crashed job is lost with exit -1 and passes on its automatic retry; a stalled one is lost with exit -1; a job that finished twice is recorded once; one environment acts for each job (R8, R9, R20, R21) |
| Fairness | one pipeline floods 1,000 jobs, then five submit 10 each | each small pipeline's first job is reserved within ADR 0005's bound, the aging threshold plus the pipelines eligible, 16 rounds of queue a after it becomes runnable (R16); fair share serves the small pipelines first, in the order they submitted |

Every scenario must hold at least 200 environments at once.

## Invariants

The monitor (`test/load/monitor`) samples every capacity counter each 500 ms through `threshctl capacity -watch` and fails the scenario on the first counter over its limit (R11, R12). Configuring a limit writes its counter and the suite seeds before the watch starts, so every limited counter is sampled from the first sample. Each 15 seconds it reads every job, and fails on one holding an environment, from provisioning until it ends, whose state and version haven't changed for 6 minutes (R1, R2), and on a runnable one that hasn't moved for 6 minutes while no counter reached its limit (R16); a job waiting behind a full counter waits as long as the jobs ahead of it take. Once a scenario's builds end, every job must have ended and every environment be terminated or failed, `threshctl capacity -audit` must find no environment counted and no drift, and each normal job's stored log must be the one its agent wrote (R10).

## Measurements

`docs/load/report.md` gives, for each scenario, the edge's latency and DynamoDB capacity per operation, read and written apart, the time from a job becoming runnable to its environment's reservation, which is the wait for capacity, and from the reservation to the load driver's first provisioning request for it, admitted or not, which is the control plane's own latency, the DynamoDB capacity, read and written apart, and the duration of each reactor, scheduler, timers and compactor invocation, the streams handler's lag and the records it delivered, scheduling passes a minute, and the Lambda invocations each shim made per function. The `test/load/report` package documentation says which log line each comes from. The figures describe the local stack, whose emulators and Lambda runtime emulator differ from AWS (`docs/local-limitations.md`); they compare runs on one machine, not deployments. `docs/capacity.md` sizes a deployment from the Saturation scenario: after regenerating the report, `go run ./internal/tools/capmodel` recomputes it, and a `unit` spec fails until it does. A call DynamoDB refuses, such as a failed conditional write or a canceled transaction, returns no consumed capacity, so the capacity figures leave out what contended writes cost.

The suite compares the host's clock with times the containers stamped, and refuses to run when the two differ by more than 2 seconds; the 60-second quiet window after the drain allows that much.

## Against a deployment in AWS

`THRESH_LOAD_TARGET=aws` runs the same scenarios against a deployment in AWS whose backend is `fake`, such as the sandbox, which it must have to itself; `docs/development.md` ("Load") gives the command, the variables, the profile it needs, the checks it makes before it seeds, and what a run costs. The synthetic agents run in the suite's process, one for each environment the deployment provisions on the run's queues, found by listing each queue's live environments (`test/load/agenthost`), and they reach the deployment's edge through the fault proxy, running on the same machine. The jobs that run for a duration run for at least `THRESH_LOAD_AWS_JOB_SECONDS`, 150 seconds when unset, since the fake backend admits about 2 environments a second and 200 held at once need each to last over 100 seconds. The invariants are those above, read through `threshctl -aws`, except the two that read the functions' logs, which are in CloudWatch: quiet once drained is checked from the items and the counters, no environment live or reserved and every counter at zero for 60 seconds, and one environment acting for each job from the agents' own exchanges. The report lists both.

`docs/load/report-aws.md` holds what the suite's own process can measure: the account's Lambda concurrency when the run began, total and unreserved, read with `GetAccountSettings`; the checks the run made otherwise than locally; each edge operation's latency as the agents saw it, from their exchanges, which includes the network path from the machine to the deployment, and its answers counted as 2xx, 429, 5xx, other and none, with the requests canceled by stopping an agent once its environment ended counted apart and left out of the latencies, and the 503s the fault proxy answered itself counted for the scenario, since it doesn't record their operations; the time from a job becoming runnable to its environment's reservation, from the items, as locally; and each native API or Parameter Store call the suite retried, with its Connect or AWS error code. The rest of the local report, the reservation to the provisioning request, the streams handler's lag, scheduling passes, the edge's own latency and DynamoDB capacity, and each function's invocations, is named there as needing CloudWatch. It names the deployment, not its domain. `docs/load/cloudwatch-aws.md` records what CloudWatch showed of the run of 2026-12-19 against the sandbox, read by hand, which no run regenerates: each function's invocations, concurrency, duration, errors and throttles, the table's consumed units, throttles, conflicts and server errors, the queues, what the functions logged, and the run's cost.
