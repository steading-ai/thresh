# Acceptance

The whole Thresh system, verified together on one tree, locally and with no network. This page records the run that accepts it; `docs/development.md` ("Acceptance") says how to repeat it.

## The run

- **Date:** 2026-12-18, 01:51 to 02:42 UTC (50 minutes 39 seconds).
- **Commit:** `b73cbb4`, checked out into an empty repository with no remote. The commit that lands this page differs from it only by this page and the two documents the run rewrote, `docs/load/report.md` and `docs/capacity.md`'s generated tables.
- **Machine:** Mac16,12, Apple M4 with 10 CPUs and 32 GiB, macOS 27.0.1 (26A434). Docker Desktop, engine 29.9.3 (linux/arm64) with 10 CPUs and 7.7 GiB. Go 1.27.4, Docker Compose v5.8.1.
- **Before the network was cut:** the caches `mise run fetch` fills were already present. In the new checkout, `mise run fetch` stopped at the agent image's Alpine packages, which no longer match `images/agent/APK.lock` (see [Residual risks](#residual-risks)); the cached, locked packages built the image, with `mise run image:agent` under the sandbox below.
- **Command:** with `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_PROFILE` and `AWS_SESSION_TOKEN` unset, which `test/acceptance.sh` also does, and outbound network denied but for loopback:

  ```bash
  P='(version 1)(allow default)(deny network-outbound (remote ip))(deny network-outbound (remote unix-socket (path-regex #"^/private/var/run/mDNSResponder")))(allow network-outbound (remote ip "localhost:*"))'
  sandbox-exec -p "$P" env MISE_OFFLINE=1 mise run acceptance
  ```

- **Outcome:** exit status 0. Afterwards no container of a Thresh stack or environment was left (`docker ps --all --filter label=thresh.run_id` was empty), and each stack was removed with its volumes, so no environment table outlived its run; the e2e suite's checks after every spec find no environment left and no counter drift (`test/e2e/invariants_test.go`), and the load monitor ends each scenario the same way (`test/load/monitor`).

## The demonstrations

| # | Demonstration | Specs | Outcome |
|---|---|---|---|
| 1 | The full pipeline with real agents: DAG dependencies, matrix, parallelism, dynamic upload, retries, cancellation, artifacts, meta-data, annotations, secrets, OIDC and cache, with every environment container gone afterwards | [`test/e2e/m2_test.go`](../test/e2e/m2_test.go), [`test/e2e/m4_test.go`](../test/e2e/m4_test.go) | passed |
| 2 | Capacity: limits never exceeded, excess work queued, priority and fairness observed, expiry and spending stopping work | [`test/e2e/m3_test.go`](../test/e2e/m3_test.go) | passed |
| 3 | The native interface: the `thresh` CLI and MCP server submit, observe, cancel and inspect capacity within the footprint budget | [`test/e2e/m5_test.go`](../test/e2e/m5_test.go) | passed |
| 4 | Load: at least 200 concurrent environments through the real HTTP edge, no limit exceeded, no pipeline starved, every killed environment's job recovered | [`test/load/scenarios_test.go`](../test/load/scenarios_test.go) | passed, 4 of 4 in 31 m 41 s |
| 5 | Fault injection: the invariants under dropped, delayed, duplicated and failed requests | [`test/e2e/faults_test.go`](../test/e2e/faults_test.go) | passed |
| 6 | Compatibility: the matrix answers all 55 operations, each of the 40 `supported` ones names a conformance spec and an e2e spec, and the open-question triage classes each of its 154 IDs | [`internal/compat`](../internal/compat) | passed, 35 of 35 |
| 7 | Traceability: `go run ./internal/tools/tracereq -strict` | [`internal/tools/tracereq`](../internal/tools/tracereq) | passed: 37 of 37 requirements and 40 of 40 supported operations have a spec |
| 8 | Documentation: `docs/local-limitations.md` names every local stand-in and each section cites its source; `docs/capacity.md` cites every figure | [`internal/conformance/limitations_test.go`](../internal/conformance/limitations_test.go), [`internal/tools/citecheck`](../internal/tools/citecheck) | passed, in the unit label's 1,800 specs |
| 9 | Foundation: `gk check` and `hk check --all` | | passed |

Demonstrations 1, 2, 3 and 5 are the e2e suite's 80 specs labelled `acceptance`, which passed in 15 minutes 45 seconds on one stack. The conformance specs the matrix names are `unit` specs, which ran with the rest of the unit label, 1,800 specs, all passing; its e2e specs are all in `m4_test.go`.

## Measurements

From [`docs/load/report.md`](load/report.md), which this run generated. Every scenario peaked at the global limit of 200 environments.

| Scenario | Jobs | Duration | Wait for capacity, p50 / p95 | Reservation to provisioning, p95 | Streams handler lag, p95 | Scheduling passes a minute |
|---|---:|---:|---:|---:|---:|---:|
| [Saturation](load/report.md#saturation) | 600 | 6m10s | 132 s / 261 s | 21.0 s | 3.8 s | 152.2 |
| [Burst and drain](load/report.md#burst-and-drain) | 400 | 3m32s | 27 s / 127 s | 23.4 s | 12.3 s | 164.6 |
| [Chaos](load/report.md#chaos) | 275 | 8m34s | 17 s / 362 s | 16.8 s | 11.0 s | 29.9 |
| [Fairness](load/report.md#fairness) | 1050 | 11m13s | 287 s / 555 s | 56.2 s | 9.5 s | 104.2 |

At Saturation, `job.acquire` answered at p95 507 ms and `logs.chunk.upload` at p95 109 ms over 38,981 chunks. `docs/capacity.md`'s tables are recomputed from these figures: about $12.29 of control plane for 1,000 job-hours, and the first adjustable quota reached is Lambda concurrency, at about 8,148 environments of the model's jobs. API Gateway's account rate follows at about 8,156, within 0.1%, and came first in the previous full run, at `0d06843`; their order rests on the local stack's latencies, which the measurement plan in `docs/capacity.md` settles on AWS.

## Residual risks

What only AWS can retire: each entry of `docs/local-limitations.md`. The deployment epic proves these:

- [Go response streaming on Lambda](local-limitations.md#go-response-streaming-on-lambda)
- [Gzip request bodies through the HTTP API](local-limitations.md#gzip-request-bodies-through-the-http-api)
- [Delivery of a stream's messages](local-limitations.md#delivery-of-a-streams-messages)
- [Binary bodies through the REST STREAM integration](local-limitations.md#binary-bodies-through-the-rest-stream-integration)
- [API Gateway quotas and timeouts](local-limitations.md#api-gateway-quotas-and-timeouts)
- [Lambda concurrency, scaling and cold starts](local-limitations.md#lambda-concurrency-scaling-and-cold-starts)
- [DynamoDB throughput, partitions and transactions](local-limitations.md#dynamodb-throughput-partitions-and-transactions)
- [DynamoDB Streams shards and retention](local-limitations.md#dynamodb-streams-shards-and-retention)
- [DynamoDB latency and throughput](local-limitations.md#dynamodb-latency-and-throughput)
- [DynamoDB TTL timing](local-limitations.md#dynamodb-ttl-timing)
- [IAM, SigV4 and session policies](local-limitations.md#iam-sigv4-and-session-policies)
- [KMS signing](local-limitations.md#kms-signing)
- [OIDC](local-limitations.md#oidc)
- [Container credential provider over HTTPS](local-limitations.md#container-credential-provider-over-https)
- [EventBridge Scheduler timing and retries](local-limitations.md#eventbridge-scheduler-timing-and-retries)
- [S3 behaviour beyond what the spike measured](local-limitations.md#s3-behaviour-beyond-what-the-spike-measured)
- [The cache bucket in Moto](local-limitations.md#the-cache-bucket-in-moto)
- [SQS FIFO high-throughput mode](local-limitations.md#sqs-fifo-high-throughput-mode)
- [The SQS event-source mapping](local-limitations.md#the-sqs-event-source-mapping)
- [Concurrent invocations of one Lambda container](local-limitations.md#concurrent-invocations-of-one-lambda-container)
- [Environments reading their acquisition token](local-limitations.md#environments-reading-their-acquisition-token)

The EC2 backend's own epic proves these:

- [EC2 Fleet capacity, Spot and API rate limits](local-limitations.md#ec2-fleet-capacity-spot-and-api-rate-limits)
- [Container resource limits](local-limitations.md#container-resource-limits)

Besides those, Alpine's repositories keep only a package's latest release, so whenever Alpine replaces a locked package, a machine without the cache can't fetch the agent image's packages until `images/agent/APK.lock` is refreshed and reviewed, as `docs/development.md` ("When Alpine replaces a locked package") describes. It had happened by this run, and the lock was refreshed after it.
