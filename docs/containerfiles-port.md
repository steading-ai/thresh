# containerfiles on Thresh

[ivy/containerfiles](https://github.com/ivy/containerfiles) builds, tests, signs and publishes its container images on the production Thresh deployment (`https://thresh.stead.ing`) beside its GitHub Actions workflow, `.github/workflows/build.yml`, which stays as it is. This page compares the two on the same commits: what each built, whether it passed, how long it took, what it cost, and whether core's promoter accepts what Thresh publishes.

## Setup

- **Pipeline:** `containerfiles`, from the repository's `.buildkite/` steps. The pipeline's GitHub webhook points at `/webhooks/github` ([webhooks.md](webhooks.md)), and builds report the commit status `thresh/containerfiles`.
- **Queues:** `default` for the upload, `amd64` for lint, plan and most images, and `amd64-large` for qbittorrent, steam and sunshine. Each job runs in its own EC2 Spot instance.
- **Signing:** a publish job signs and attests each image with the KMS key ([signing.md](signing.md)). Its role allows `kms:Sign` only to builds of `main`, not pull requests, of the pipelines the deployment names.
- **Promoter:** on core, the promoter accepts a digest signed and attested either keylessly by Actions' main workflow or by the Thresh key.

## Runs compared

| Run | Commit | Thresh build | Thresh result | Thresh wall time | Actions result | Actions wall time |
|---|---|---|---|---|---|---|
| Pull request #212 | 19f2324 | 29 | passed | 18m12s | passed | 18m26s |
| Push to main | 9ab243b | 30 | passed after one retry | 30m17s | passed | 21m20s |
| Scheduled | — | — | not yet run | — | — | — |

Wall time runs from the build's creation to its last job's end. Actions' figures are the `Build images` workflow run's, from `gh run view`.

### Pull request

Both systems built all nine images and passed, with publishing skipped as it should be for a pull request. Per image:

| Image | Thresh (build 29) | Actions |
|---|---|---|
| webdav | 2m05s | 2m38s |
| valkey | 2m08s | 2m29s |
| samba | 2m11s | 2m34s |
| sunshine | 2m56s | 3m26s |
| tailscale | 5m15s | 7m05s |
| postgresql | 5m21s | 7m09s |
| zot | 7m30s | 10m27s |
| qbittorrent | 8m36s | 17m42s |
| steam | 10m18s | 9m09s |

### Push to main

Build 30 passed all 22 jobs. Its `build qbittorrent` job's first attempt exited 28, when downloading mise from GitHub's releases timed out. A retry of that job built the image and revived its publish step. containerfiles PR #213 retries that download.

The build waited on capacity: about ten Renovate pull request builds shared the deployment's four concurrent environments, so the run's wall time is mostly queueing, not building.

Publishing from Thresh signed with the KMS key. The publish jobs verified each signature against the public key, and core's promoter promoted the digests it was given, among them:

| Image | Tag | Digest | Promoted |
|---|---|---|---|
| tailscale | 1.106.5-20261218.30 | `sha256:00072e04…` | 21:51:28Z |
| samba | 4.25.3-1.fc45-20261218.30 | `sha256:a7f8d0cf…` | 21:52:10Z |

Checked with the promoter's own cosign on core, a Thresh-built samba digest is accepted with the Thresh key and refused as Actions', and an Actions-built one the other way round.

### Scheduled run

To be recorded once the pipeline's schedule has fired.

## What differs

- **Commit statuses.** Thresh reports one status per pipeline, `thresh/containerfiles`; Actions reports one check run per job.
- **Both publish.** Until Actions' publishing is turned off, every push to main publishes from both systems, and core follows whichever digest lands on `:latest` last.
- **Transparency log.** Thresh's publish uploads its KMS signatures to the public Rekor log, as Actions' keyless signing does.

## Cost

Actions bills each job by the minute, rounded up, at $0.006 a minute for a Linux 2-core x64 runner ([Actions runner pricing](https://docs.github.com/en/billing/reference/actions-runner-pricing)); containerfiles is a private repository, so its minutes are billed.

| Run | Actions jobs | Billable minutes | Actions cost | Thresh cost |
|---|---|---|---|---|
| Pull request, 19f2324 | 11 | 70 | $0.42 | about $0.08, estimated |
| Push to main, 9ab243b | 20 | 101 | $0.61 | $0.076, measured |

Cost Explorer held no figures yet for a day-old account, so Thresh's costs are computed from the instances. Each instance carries its job's ID in the tag `thresh:job-id`. Its lifetime, from launch to termination, is priced at the Spot price its type and Availability Zone had at launch (`describe-spot-price-history`), with gp3 volumes at $0.08 per GB-month (20 GB on the `amd64` and `default` queues, 60 GB on `amd64-large`) and a public IPv4 address at $0.005 an hour.

- **Build 30, measured.** EC2 still listed 19 of its 22 instances; it drops a terminated instance after about an hour, and the upload, lint and plan jobs' instances were gone. Those 19 ran 0.95 instance-hours: Spot $0.0670, volumes $0.0038, IPv4 $0.0047, $0.0755 in all. They were c7i.xlarge at $0.0661 to $0.0778 an hour, with two c7i.large at $0.0310 and one m7i.xlarge at $0.0846, since 4-vCPU types were the price-capacity-optimized choice at almost the same price as 2-vCPU ones.
- **Build 29, estimated.** Its 12 jobs' durations, each with 75 seconds of boot, at $0.07 an hour on `amd64` and $0.03 on `default`, come to 1.03 instance-hours and about $0.081. The same estimate gives build 30 $0.10 against the $0.0755 measured, so it errs high.
- **Control plane.** All of 2026-12-18, test and smoke builds included, cost about $0.04: 20,137 Lambda invocations on arm64 using about 260 GB-seconds ($0.0075), and DynamoDB on-demand at 67,671 read and 39,014 write request units ($0.032). The five KMS keys cost about $5 a month whatever runs.

So a containerfiles build costs Thresh 5 to 7 times less than it costs Actions, before the fixed monthly cost of the keys.

## Spot interruptions

None seen in builds 29 and 30.
