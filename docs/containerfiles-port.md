# containerfiles on Thresh

[ivy/containerfiles](https://github.com/ivy/containerfiles) builds, tests, signs and publishes its container images on the production Thresh deployment (`https://thresh.stead.ing`) in place of its GitHub Actions workflow, `.github/workflows/build.yml`, which ran beside it until it was disabled on 2026-12-19 and is still in the repository. This page compares the two on the same commits: what each built, whether it passed, how long it took, what it cost, and whether core's promoter accepts what Thresh publishes.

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

Thresh's wall time runs from the build's creation to its last job's end. Actions' is the `Build images` workflow run's, from its creation to its completion as `gh run view` reports them. Both include time spent waiting for a machine.

### Pull request

Both systems built all nine images and passed, with publishing skipped as it should be for a pull request. Each time below is one image's build job. Thresh's runs from the agent starting the job, after its instance has booted, which takes about 20 seconds, to the job's end. Actions' is the job's duration, which includes its runner's set-up steps. In build 30, whose instances are listed under Cost, Thresh's `amd64` and `amd64-large` instances mostly had 4 vCPUs, against Actions' 2-core runner, which likely accounts for most of the difference. Why steam was slower on Thresh hasn't been looked into.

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

The build ran while Renovate's pull request builds were also running, under the deployment's limit of four concurrent environments at the time, which is now eight. How long its jobs waited for an environment wasn't measured, so how much of the nine minutes it lost to Actions was waiting is unknown.

Publishing from Thresh signed with the KMS key. The publish jobs verified each signature against the public key, and core's promoter promoted the digests it was given, among them:

| Image | Tag | Digest | Promoted |
|---|---|---|---|
| tailscale | 1.106.5-20261218.30 | `sha256:00072e04…` | 21:51:28Z |
| samba | 4.25.3-1.fc45-20261218.30 | `sha256:a7f8d0cf…` | 21:52:10Z |

Checked with the promoter's own cosign on core, a Thresh-built samba digest is accepted with the Thresh key and refused as Actions', and an Actions-built one the other way round.

### Scheduled run

Build 143, the pipeline's first scheduled build, passed all 21 jobs on 2026-12-19. Its schedule, `17 9 * * *` in UTC like `build.yml`'s, created it at 09:17:47, 47 seconds after the cronline, through EventBridge Scheduler and the scheduler function. It started at 09:18:14 and finished at 09:38:08: 20 minutes 21 seconds of wall time from its creation, 19 minutes 53 from its start. Actions ran no counterpart, since `build.yml` was disabled on 2026-12-19 at the owner's request.

A scheduled build plans every image, so it built all nine. The upload, lint and plan jobs took 3, 24 and 3 seconds. The image builds took from 2 minutes 56 seconds for sunshine to 8 minutes 55 for tailscale, and each publish 2 to 4 seconds, valkey's 16. zot, on `amd64-large`, started about ten minutes after the others and took 7 minutes 52, making it the last image; the build finished 26 seconds after its publish.

It was the first build on environment images whose component the image pipeline reads from S3, and they booted and ran every job. Its 21 instances ran 0.98 instance-hours with no Spot interruption and cost $0.0575: $0.0484 of Spot, $0.0042 of volume and $0.0049 of public IPv4 address, measured from each instance's Spot price at its zone and time. More of its jobs ran on `c7i.large` than build 30's did, so its rate, about $0.059 an instance-hour, was lower than build 30's $0.080.

## What differs

- **Commit statuses.** Thresh reports one status per pipeline, `thresh/containerfiles`; Actions reports one check run per job.
- **Who publishes.** While both ran, every push to main published from both systems, and core followed whichever digest landed on `:latest` last. Since `build.yml` was disabled on 2026-12-19, only Thresh publishes.
- **Transparency log.** Thresh's publish uploads its KMS signatures to the public Rekor log, as Actions' keyless signing does.

## Cost

Actions bills each job by the minute, rounded up, at $0.006 a minute for a Linux 2-core x64 runner ([Actions runner pricing](https://docs.github.com/en/billing/reference/actions-runner-pricing)); containerfiles is a private repository, so its minutes count against the account's monthly included minutes and are billed past them. The Actions costs below are the list price of the minutes, what they cost once the included minutes are spent.

| Run | Actions jobs | Billable minutes | Actions cost | Thresh cost |
|---|---|---|---|---|
| Pull request, 19f2324 | 11 | 70 | $0.42 | about $0.07, estimated |
| Push to main, 9ab243b | 20 | 101 | $0.61 | about $0.08, measured for 19 of 22 jobs |

Cost Explorer held no figures yet for a day-old account, so Thresh's costs are computed from the instances. Each instance carries its job's ID in the tag `thresh:job-id`. Its lifetime, from launch to termination, is priced at the Spot price its type and Availability Zone had at launch (`describe-spot-price-history`), with gp3 volumes at $0.08 per GB-month (20 GB on the `amd64` and `default` queues, 60 GB on `amd64-large`) and a public IPv4 address at $0.005 an hour.

- **Build 30, measured.** EC2 still listed 19 of its 22 instances; it drops a terminated instance after about an hour, and the upload, lint and plan jobs' instances were gone. Those 19 ran 0.95 instance-hours: Spot $0.0670, volumes $0.0038, IPv4 $0.0047, $0.0755 in all. The 19 were c7i.xlarge at $0.0661 to $0.0778 an hour, with two c7i.large at $0.0310 and one m7i.xlarge at $0.0846, since 4-vCPU types were the price-capacity-optimized choice at almost the same price as 2-vCPU ones. The three missing jobs each ran under a minute after boot, so at those rates they add under $0.01, for about $0.08 in all.
- **Build 29, estimated.** Its 12 jobs' durations, each with the measured mean of 28 seconds of overhead, at $0.07 an hour on `amd64` and $0.03 on `default`, come to 0.87 instance-hours and about $0.068. The same estimate gives build 30's 22 jobs about $0.079, against about $0.08 from its instances.
- **Overhead, measured.** Across 23 production jobs on the morning of 2026-12-19, joined to their instances by the `thresh:job-id` tag, an instance ran a median of 20.5 seconds longer than its job: 19 seconds from launch to the job's start, 17 to 40, and under a second from the job's end to the termination request, after which EC2 stops billing. EC2 bills at least 60 seconds an instance, so a job under about 40 seconds pays more; counting that, the mean was 28 seconds. Altogether the 23 instances billed 6,792 seconds for 6,143 seconds of jobs, 9.6% overhead. An environment canceled after its launch pays the 60-second minimum for nothing.
- **Control plane.** All of 2026-12-18, test and smoke builds included, cost about $0.04: 20,137 Lambda invocations on arm64 using about 260 GB-seconds ($0.0075), and DynamoDB on-demand at 67,671 read and 39,014 write request units ($0.032). The five KMS keys cost about $5 a month whatever runs.

On these two builds, Actions' list price is 6.2 times Thresh's instance cost for the pull request ($0.42 against $0.068) and 7.7 to 8.1 times for the push to main ($0.61 against $0.079 estimated or $0.0755 measured for 19 jobs). The ratios leave out the control plane, a few cents a day shared by every pipeline, and the keys' fixed $5 a month, and rest on one build of each kind.

### A month of containerfiles

Between 2026-11-18 and 2026-12-18, `build.yml` ran 1,000 times: 890 for pull requests, most of them Renovate's, 88 for pushes and 22 on its schedule. Those runs held 6,011 jobs that ran 295 job-hours, counted from each job's start to its end with the GitHub API, and 21,519 billable minutes, $129 at list price.

On Thresh each job adds the measured mean of 28 seconds, so those jobs come to about `295 + 6,011 × 28 s ≈ 342` instance-hours. Thresh also runs an upload job for each build, which Actions has no counterpart for: 1,000 more instances on `default`, each billed EC2's 60-second minimum, so about 17 instance-hours at roughly half the `amd64` rate. At build 30's measured `$0.0755 / 0.95 h ≈ $0.080` an instance-hour, Spot, volume and address together, the instances come to about $28 a month.

That is an estimate, and its errors run both ways. It runs high because it keeps Actions' durations, which include each runner's set-up steps, though Thresh's 4-vCPU instances built most images faster. It runs low because its rate is one build's, on one day's Spot prices; because the `amd64-large` jobs, the longest, have 60 GB volumes and may get larger instance types than the sample's; and because it counts no retries. Even at twice the rate, the instances would cost about $56 a month.

| Item | A month |
|---|---:|
| Instances for containerfiles' builds | about $28 |
| KMS keys, five at $1 | $5 |
| Route 53 hosted zone | $0.50 |
| Lambda and DynamoDB requests | about $1.20 |
| **Total, before the items below** | **about $35** |

The requests line takes 2026-12-18's whole-deployment figure, about $0.04 for a day whose containerfiles builds ran up to number 52, with the day's test and smoke builds besides, as a day's worth; containerfiles averaged about 33 builds a day over the month, so the figure is about right for it.

Not in the total, since Cost Explorer will give them once a month of usage has settled there: CloudWatch Logs ingestion and storage, S3 storage of job logs and of artifacts, which the deployment deletes after `artifact_retention_days` (`docs/deployment.md`, "Artifact retention"), DynamoDB storage past its free 25 GB, and the point-in-time recovery the module turns on for the table, priced by the table's size. The total leaves the deployment's $100 a month budget about $65 for them and for other pipelines, and about $37 if the instance rate doubles.

## Spot interruptions

None in builds 29, 30 and 143. Every instance EC2 still listed for them ended with the reason "User initiated", none with a Spot interruption's, and the reactor, which receives EC2's Spot interruption warning for every instance, logged none during any of them.

## For retiring the Actions workflow

Established by these runs:

- Thresh builds every image of a pull request and a push to main, and passes them as Actions does.
- What Thresh publishes is signed with the KMS key, and core's promoter accepts it.
- A build costs Thresh several times less than Actions' list price.
- The schedule fires within a minute of its cronline, and a scheduled build of every image passes, for about $0.06 of instances.

Still open:

- **The one retry.** Build 30 needed a retry for a download timeout Actions didn't hit in the same run. containerfiles PR #213 now retries that download, and no run since has shown whether that was enough.
- **Publishing from both systems.** While both publish, core follows whichever digest lands on `:latest` last. `build.yml` was disabled on 2026-12-19, so only Thresh publishes now; deleting the workflow is the remaining step.
