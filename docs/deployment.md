# Deploying Thresh to AWS

How to deploy Thresh into an AWS account from `contrib/terraform/`, bootstrap its first operator token, and tear it down again, with what each step needs and what it costs. [ADR 0009](adr/0009-packaging-and-deployment.md) records the decisions behind the module; [ADR 0006](adr/0006-ingress-and-native-api.md) its ingress.

The module is built and checked offline (`mise run tf:check`), and its `prod` configuration, `contrib/terraform/prod/`, was first applied on 2026-12-18 as the deployer, with the fake backend: that apply proved the deployer policy, the OpenTofu `s3` backend with S3's lock file, the custom domain, the first operator token and the operator configuration's seed. The sandbox deployment (thresh#107) proves the rest of its paths, and the AWS behaviours `docs/local-limitations.md` lists remain unverified until this epic's later nodes prove them.

## What you need

- **An AWS account and a Region.** Use an account that runs nothing else, since the deployer policy below may create, change and delete resources across several services. Every price on this page is for `us-east-1`.
- **A bucket name nobody has taken.** S3 bucket names are global, and the deployment's buckets are named `<name>` and `<name>-cache`, so `thresh` itself is already taken by another account; choose a `name` that starts with `thresh` and is free, as the sandbox's `thresh-sandbox` must be.
- **A domain with a Route 53 public hosted zone.** The module adds the certificate's DNS validation records and the domain's alias record to the zone, so the zone must be in the same account. A delegated subdomain, such as `ci.example.com` with its own hosted zone and NS records in the parent domain, works as well as an apex domain. You supply the domain as `domain_name` and the zone's ID as `zone_id`.
- **A state backend.** The module declares none (ADR 0009, "State"). The sandbox's configuration, `contrib/terraform/sandbox/`, uses the `s3` backend with S3's lock file, in a bucket with versioning on, which you create before the first `init`. Give it a name that doesn't start with `thresh`: the deployer policy may empty buckets named `thresh*`. Whether OpenTofu's `s3` backend locks with the lock file alone is unverified (ADR 0009); the sandbox deployment verifies it.
- **A profile with the deployer policy.** A local AWS profile whose identity holds `contrib/terraform/deployer-policy.json`, below, and access to the state bucket.
- **EC2's Spot service-linked role, where `backend` is `ec2`.** EC2 uses `AWSServiceRoleForEC2Spot` to launch Spot instances, and the reactor's policy can't create it, so create it once per account before the first build, in the account's own configuration (an `aws_iam_service_linked_role` for `spot.amazonaws.com`) or with `aws iam create-service-linked-role --aws-service-name spot.amazonaws.com` ([service-linked role for Spot Instance requests](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/service-linked-roles-spot-instance-requests.html)). The module doesn't declare it, since an account has one and a second deployment in it would conflict. In an account that already has it, the command fails, saying so, which is harmless. EC2 Fleet's own service-linked role isn't needed: the backend's fleets are `instant`, which don't require it ([EC2 Fleet prerequisites](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/ec2-fleet-prerequisites.html)).
- **A budget.** An AWS Budgets cost budget with an alert costs nothing ([Expected cost](#expected-cost)). Set one at the amount you approve.
- **The repository's tools.** `mise install` and `mise run fetch`, once, as `docs/development.md` describes.

## The deployer's permissions

`contrib/terraform/deployer-policy.json` is the policy whoever runs `plan`, `apply` and `destroy` needs for the module's resources: the create, read, update, tag and delete actions of DynamoDB, S3, SQS, KMS, EventBridge Scheduler, Lambda, CloudWatch Logs and alarms, SNS topics for the alarms to notify, API Gateway, ACM and Route 53, and `sts:GetCallerIdentity`; the item reads and writes `threshctl` makes on the table for the first operator token and the operator configuration; for teardown, deleting objects from buckets named `thresh*`, listing launch templates and deleting those tagged with a `thresh*` deployment, and `tag:GetResources`; API Gateway's service-linked role, which its first custom domain name creates; and, where `environment_image` is true, the EC2 environment image's Image Builder pipeline, its build role and instance profile, attaching only the two AWS-managed policies that role needs, and Image Builder's service-linked role. Its IAM actions, `iam:PassRole` among them, are limited to roles whose names start with `thresh`, as the deployment's roles do when `name` is `thresh` or starts with it, as the sandbox's `thresh-sandbox` does. Change that pattern if you choose another `name`. Since the deployer may create a `thresh` role with any policy and pass it to a function, the policy makes its holder an administrator of whatever such a role can be given: hence an account that runs nothing else. The table statement lets the deployer read every item, token hashes among them, which bootstrapping the first token needs.

A unit spec, `contrib/terraform/deployer_test.go`, names the actions each resource and data source type in the module calls and fails when the module declares a type it doesn't weigh, or when the policy omits an action one needs. The spec proves the policy covers every type; the first apply proves the actions suffice.

The policy doesn't cover the state backend. Grant the profile, on the state bucket, `s3:ListBucket`, and `s3:GetObject`, `s3:PutObject` and `s3:DeleteObject` on the state key and its lock file, `<key>.tflock` ([OpenTofu's S3 backend](https://opentofu.org/docs/language/settings/backends/s3/)), and the KMS key's use if the bucket encrypts with one.

## Deploying

The steps run from the repository's root with the profile in `AWS_PROFILE`, here for the sandbox's configuration. A consumer's own root configuration calls `contrib/terraform/` with its own values in the same way.

1. Build the function packages. `mise run package` writes each function's package to `.thresh/dist/<function>.zip` and prints its SHA-256 hash; the same commit always builds the same bytes (`docs/development.md`).

   ```bash
   mise run package
   ```

2. Initialise the configuration against the state bucket. Unlike `mise run tf:check`, which installs the pinned provider from `mise run fetch`'s mirror, `init` here fetches it from the registry, so it needs the network.

   ```bash
   tofu -chdir=contrib/terraform/sandbox init \
     -backend-config="bucket=<state bucket>" \
     -backend-config="key=thresh-sandbox.tfstate" \
     -backend-config="region=<region>"
   ```

3. Plan, with the Region, the domain, its zone, and the edge's URL as an environment reaches it, which is the domain's `/v3`.

   ```bash
   tofu -chdir=contrib/terraform/sandbox plan -out=thresh.plan \
     -var="region=<region>" \
     -var="domain_name=<domain>" \
     -var="zone_id=<hosted zone ID>" \
     -var="edge_endpoint=https://<domain>/v3"
   ```

4. Read the plan, then apply it. The certificate's validation waits for its DNS records to resolve, which can take several minutes. For several minutes after the API mapping is created, every path the HTTP API serves on the custom domain answers 403 `{"message":"Forbidden"}` without invoking a function; on 2026-12-18 it took nine.

   ```bash
   tofu -chdir=contrib/terraform/sandbox apply thresh.plan
   ```

   `tofu -chdir=contrib/terraform/sandbox output -json thresh` reports the module's outputs; its `endpoints` names the agent's endpoint, `https://<domain>/v3`, the native API's base URL, and the stream mapping's.

5. Issue the first operator token. No token can issue the first one, so `threshctl` writes it straight into the table with your AWS credentials, which IAM on the table trusts, and prints it once (`docs/security.md`, "Native API token"). `-aws` makes `threshctl` use the AWS SDK's credentials and Region rather than a local stack; the table is named by the deployment's `name`.

   ```bash
   AWS_REGION=<region> go run ./cmd/threshctl -aws token -scopes operate -table thresh-sandbox
   ```

   Keep the token in a secret store: it isn't shown again. Every later token is issued through `OperatorService.CreateToken` with it, for example with `thresh token create` (`docs/cli.md`).

6. Load the operator configuration: clusters, queues, pipelines and limits, from a file in `config/dev.yaml`'s format, with `threshctl -aws seed -table thresh-sandbox <file>`, or create them through the native API with the operator token. `config/dev.yaml` itself names the local stack's backends and image; a deployment's file names the backend the deployment runs and its image, which thresh#112 and thresh#113 settle.

## Schedule groups

The reactor, the scheduler and the api keep every EventBridge Scheduler schedule they arm, deadlines, pipeline schedules and the reconciler's `thresh-reconciler`, in the group `THRESH_SCHEDULE_GROUP` names, and each refuses to start without one rather than fall back on the account's default group. The module creates a group named after the deployment, its `scheduler.group` output, and sets it as `THRESH_SCHEDULE_GROUP` in the reactor's, the scheduler's and the api's environment. Every deployment has its own group: the reconciler's schedule has the same name in every deployment, so two deployments in one account and Region that share a group retarget it at each other's timers queue and delete it under each other.

The functions' policies grant the Scheduler actions on that group alone: `arn:aws:scheduler:<region>:<account>:schedule/<group>/*` for the reactor and the scheduler, and `arn:aws:scheduler:<region>:<account>:schedule/<group>/pipeline-schedule-*` for the api.

**Cutover.** A deployment whose schedules are in the default group moves to its own when the module that sets its group is applied. (a) One-time deadlines already in `default` need nothing: each targets the deployment's own timers queue and deletes itself once it fires, and the timers function applies a fired deadline only while the item is still at the epoch the timer carries, so one the deployment has since re-armed in its group, or ended, is dropped; the last of them fire within the longest deadline configured, up to the 30-day job expiry. (b) Pipeline schedules in `default` keep firing their builds, but once a schedule's record is next written, its group copy takes over and the `default` copy's timers carry a stale epoch, which the timers function drops at every firing, and the api can no longer delete it. Move each after the apply, with credentials that may manage both groups: create it in the group as it stands, then delete it from `default`. Both copies carry the same epoch, and a pipeline schedule builds once per firing whatever the number of timers sent for it (ADR 0003, "One build per firing"), so the overlap builds nothing twice. Take only the schedules whose target is this deployment's timers queue, since another deployment's are in `default` too. (c) Once every deployment in the account and Region has moved, delete `thresh-reconciler` from `default`; until then a deployment still there uses it. (d) The grants on schedule ARNs move from `schedule/default/*` to `schedule/<group>/*` in the same apply, owned with the module.

```bash
group=$(tofu -chdir=contrib/terraform/sandbox output -json thresh | jq -r .scheduler.group)  # or the deployment's name
queue=<the deployment's thresh-timers queue ARN>
for n in $(aws scheduler list-schedules --group-name default --name-prefix pipeline-schedule- \
    --query "Schedules[?Target.Arn=='$queue'].Name" --output text); do
  aws scheduler get-schedule --group-name default --name "$n" \
    | jq --arg g "$group" '{Name, GroupName: $g, ScheduleExpression, ScheduleExpressionTimezone, Description, State, FlexibleTimeWindow, Target, ActionAfterCompletion} | with_entries(select(.value != null))' \
    > schedule.json
  # Delete the default copy only once the group holds the schedule: a
  # ConflictException means the api already rewrote it there.
  if out=$(aws scheduler create-schedule --cli-input-json file://schedule.json 2>&1) || grep -q ConflictException <<<"$out"; then
    aws scheduler delete-schedule --group-name default --name "$n"
  else
    echo "$n: kept in default: $out" >&2
  fi
done
# Once every deployment in the account and Region has moved:
aws scheduler delete-schedule --group-name default --name thresh-reconciler
```

These commands are **unverified** against AWS; run them in the sandbox first.

## Artifact retention

Artifacts a job uploads to the deployment's storage are kept for `artifact_retention_days`, 30 by default, counted from each artifact's creation, as Buildkite's artifact retention is ([Buildkite's documentation](https://buildkite.com/docs/pipelines/configure/artifact-retention)). One setting serves every pipeline. It sets the store bucket's `artifacts` lifecycle rule, which deletes the objects under `artifacts/`, and the edge's and the API's `THRESH_ARTIFACT_RETENTION_DAYS`, past which they read an artifact as expired: an agent's search for finished artifacts leaves it out, and the native API lists it `EXPIRED` and refuses its download. Its record and its build stay. Shortening the setting deletes every artifact older than the new value at the next lifecycle run, and that can't be undone. Lengthening it brings no deleted artifact back: one past the old value whose object is gone reads as finished again, and its download URL answers 404. An artifact the job sent to its own `BUILDKITE_ARTIFACT_UPLOAD_DESTINATION` is the job's to keep, and never expires here.

## Expected cost

Prices are for `us-east-1`, from AWS's pricing pages or the AWS Price List API, read on the dates their footnotes give. [`docs/capacity.md`](capacity.md) prices running work in detail; this section covers what a deployment costs when idle and what this epic's verification spends.

### Idle

With no work, a deployment runs no compute: no function is invoked on a schedule, and the reconciler's rate schedule exists only while builds or environments are active ([R17](requirements.md), [`docs/capacity.md`](capacity.md), "Idle cost"). What it still pays each month:

| Item | Price | Idle a month |
|---|---|---:|
| The KMS signing key | $1 a key a month[^kms-price] | `1 × $1 = $1.00` |
| The Route 53 hosted zone, if created for the deployment | $0.50 a zone a month for the first 25 zones[^r53-price] | `1 × $0.50 = $0.50` |
| Route 53 queries for the domain's alias record | queries to an alias record that points to API Gateway are free[^r53-alias] | `$0` |
| The ACM certificate | public certificates are free[^acm-price] | `$0` |
| DynamoDB storage | $0.25 a GB-month, the first 25 GB free[^ddb-price] | `$0` up to 25 GB |
| DynamoDB point-in-time recovery, which the module turns on | $0.20 a GB-month of the table's size[^ddb-pitr] | by the table's size |
| S3 storage of logs and artifacts | $0.023 a GB-month[^s3-price] | by what is kept |
| CloudWatch Logs storage | $0.03 a GB-month[^cwl-price] | by what is kept |
| The Lambda event-source mappings' polling of the SQS queues | SQS requests, the first million a month free[^sqs-price] | `$0` within the free tier for two deployments, December 2026 |

An idle deployment costs `$1.00 + $0.50 = $1.50` a month and its storage and backups, plus any SQS polling past the free tier. Through 2026-12-22, with the 12 SQS event-source mappings of prod and the sandbox polling in one account, Cost Explorer's estimate of the account's SQS cost for December was $0, the requests within the free tier.

Each deployment's EventBridge rule for EC2 matches every instance of the account, since an instance state-change event carries the instance's ID and no tags. With more than one deployment in an account, each deployment's reactor is invoked for the other deployments' instances and ignores them: an idle deployment's reactor runs about once for each state change of another deployment's instance, and does no work. A deployment alone in its account has none of these invocations.

thresh#115's acceptance run measured a sandbox through 30 minutes of idleness, from 2026-12-22T23:50Z, 17 minutes after its work drained, while prod shared the account: the edge, API, scheduler, timers and compactor functions were invoked 0 times, the table consumed 0 write units, and the reactor was invoked 34 times, as many times as its EC2 events queue received messages over the window and the minute before it, with no instance of the sandbox running in the window.

### Verifying the deployment

The epic's AWS work is small in volume. Each row estimates its node's spend at the prices above and below, with the assumption it rests on. The rows before thresh#115 assume `t4g.small` environments and `c7g.large` image builds; thresh#115's prices its environments as `c7g.large`, the smallest that thresh#113 chose for environments (`ec2.InstanceTypes`), at the on-demand rate. They launch as Spot, so each estimate is at most what those hours cost.

| Node | What runs | Estimate |
|---|---|---:|
| thresh#107 deploy and smoke | at most 1,000 HTTP API requests and function invocations of a second at 256 MB, 10,000 write and 10,000 read units | `1000 × $1.00 / 10⁶ + 1000 × $0.20 / 10⁶ + 1000 × 1 × 0.25 × $0.0000133334 + 10⁴ × $0.625 / 10⁶ + 10⁴ × $0.125 / 10⁶ = $0.012`[^apigw-price][^lambda-price][^ddb-price] |
| thresh#108 streaming, thresh#109 ingress, thresh#110 data plane | at most 100,000 HTTP API requests and invocations of a second at 512 MB, the largest function's memory; 50 streams of 15 minutes, 1,000 REST requests; a million write and a million read units; 10,000 KMS signatures | `10⁵ × $1.00 / 10⁶ + 10⁵ × $0.20 / 10⁶ + 10⁵ × 1 × 0.5 × $0.0000133334 + 50 × 900 × 0.25 × $0.0000133334 + 1000 × $3.50 / 10⁶ + $0.625 + $0.125 + 10⁴ × $0.15 / 10⁴ = $1.84`[^apigw-price][^lambda-price][^rest-price][^ddb-price][^kms-sign] |
| thresh#111 bootstrap scoping | two `t4g.small` instances for under an hour | `2 × 1 × $0.0168 = $0.03`[^ec2-price] |
| thresh#112 and thresh#113 image and backend | up to 5 image builds of an hour on `c7g.large`, 8 GB of snapshot for a month, 20 hours of `t4g.small` environments | `5 × $0.0725 + 8 × $0.05 + 20 × $0.0168 = $1.10`[^ec2-price][^ebs-snapshot][^imagebuilder-price] |
| thresh#114 load | the four load scenarios once: 200 environments for about 30 minutes, `200 × 0.5 = 100` environment-hours of control plane | `100 × $12.29 / 1000 = $1.23` ([`docs/capacity.md`](capacity.md), "Running cost") |
| thresh#115 acceptance | Milestone 2's pipelines on 29 `c7g.large` environments of 5 minutes each, as many environment-hours of control plane, and 16 CloudWatch metrics read: each function's invocations, the table's writes and the EC2 events queue's receives, over the run and over the idle window | `29 × 5 / 60 × $0.0725 + 29 × 5 / 60 × $12.29 / 1000 + 16 × $0.01 / 1000 = $0.21`[^ec2-price][^cw-gmd] |
| The month's fixed cost | the key and the hosted zone | `$1.50` |

The sum is `$0.012 + $1.84 + $0.03 + $1.10 + $1.23 + $0.21 + $1.50 = $5.92`. Data transfer, the functions' requests past their free tiers, and reruns add to it, so **a budget of $25 for the epic's month** leaves room for several reruns of every node. No charge for an API Gateway custom domain name appears on the API Gateway pricing page or in its Price List offer, and AWS states none either way.[^rest-price] Thresh#113 decides whether environments get public IPv4 addresses, which AWS bills by the hour. An AWS Budgets budget costs nothing unless it carries actions, and the first two action-enabled budgets are free.[^budgets-price]

## Recovering discarded stream batches

The reactor's event-source mapping retries a failing batch of the table's stream five times, bisecting it to isolate the record at fault, and then gives up on it: it sends the batch's shard and sequence-number range, not its records, to the queue `<name>-stream-recovery`, and moves on (`docs/adr/0003-events-and-deadlines.md`, "Reactor"). Nothing reacts to those records until someone replays them, so a build whose records were discarded stalls: a job that never gets an environment, a build that never finishes. The queue's `ApproximateNumberOfMessages` above zero is the sign. A launch the backend refuses for want of capacity, such as EC2's Spot quota or a shortage of Spot capacity, doesn't land here: the environment waits on its launch retry and fails once the retries run out, returning its job to the scheduler (`docs/adr/0005-capacity-and-scheduling.md`, check 4). The reactor logs each refusal, `launch refused; retrying` with the environment, job, queue, refusal count, the backend's reason and `retry_at`, and the last one as `launch refused; failing the environment as capacity exhausted, its job runnable again`. A message here is a fault to fix.

Fix the fault first, such as a missing permission in the reactor's role, or a replay fails the same way. Then replay them while the stream still holds the records: it keeps each for 24 hours from when it was written, and the discard comes only after the retries, so the window is somewhat less than 24 hours from the discard.

```bash
AWS_REGION=<region> go run ./cmd/threshctl -aws stream replay -dry-run -queue thresh-prod-stream-recovery -function thresh-prod-reactor
AWS_REGION=<region> go run ./cmd/threshctl -aws stream replay -queue thresh-prod-stream-recovery -function thresh-prod-reactor
```

`-dry-run` reads each batch's records and prints what it would replay, one JSON line a message, and exits 1 if any batch can't be read whole. Without it, `threshctl` invokes the reactor with each batch's records that the mapping's filter passes, and deletes a message once the reactor has handled all of them. The reactor's handlers are idempotent (R20), so a record handled before is handled again harmlessly. It exits 1 when any message is left in the queue, each with its reason: the reactor failed the batch again, or the stream no longer holds its records. A batch past the stream's 24 hours can't be replayed: its message stays, and the builds it touched are canceled by hand. Delete such a message from the queue once they are. A replay hides each message it works on for 20 minutes and makes those it leaves visible again when it ends; one killed outright leaves them hidden until the 20 minutes pass.

The credentials it runs with need `sqs:GetQueueUrl`, `sqs:ReceiveMessage`, `sqs:DeleteMessage` and `sqs:ChangeMessageVisibility` on the queue, `dynamodb:GetShardIterator` and `dynamodb:GetRecords` on the table's stream, and `lambda:InvokeFunction` on the reactor.

## Tearing down

1. Empty the deployment's buckets, `<name>` and `<name>-cache`. The module doesn't force their deletion, so `destroy` fails on a bucket that still holds objects, logs or artifacts among them. The buckets aren't versioned, so removing every object empties them, and their lifecycle rules abort unfinished uploads.

   ```bash
   aws s3 rm s3://thresh-sandbox --recursive
   aws s3 rm s3://thresh-sandbox-cache --recursive
   ```

2. Destroy, with the same variables as the plan.

   ```bash
   tofu -chdir=contrib/terraform/sandbox destroy \
     -var="region=<region>" -var="domain_name=<domain>" \
     -var="zone_id=<hosted zone ID>" -var="edge_endpoint=https://<domain>/v3"
   ```

   Where `environment_image` was true, `destroy` keeps the environment image's Image Builder component versions, since their versions come from their content, and a later apply with the same `images/ami/` files would try to create a version that exists; delete them first (`aws imagebuilder list-component-build-versions` and `aws imagebuilder delete-component`). That such an apply fails is **unverified** until it is tried in the sandbox. The sandbox turns the table's deletion protection off; a deployment that left it on must turn it off and apply before destroying. The KMS key is scheduled for deletion after its 30-day waiting period, not deleted at once, and costs nothing while it waits.[^kms-pending]

3. Delete the environments' launch templates. The reactor creates them, not the module, so `destroy` leaves them: each is named `<name>-env-<digest>`, where the digest covers what the template holds, so a changed setting makes a new one and instances already running keep theirs (`internal/adapters/fleet`). Deleting a template doesn't stop an instance launched from it; any instance still running shows up in the next step's search. Each carries the deployment's tag, which `describe-launch-templates` filters on ([DescribeLaunchTemplates](https://docs.aws.amazon.com/AWSEC2/latest/APIReference/API_DescribeLaunchTemplates.html)):

   ```bash
   for id in $(aws ec2 describe-launch-templates --region <region> \
       --filters Name=tag:thresh:deployment,Values=thresh-sandbox \
       --query 'LaunchTemplates[].LaunchTemplateId' --output text); do
     aws ec2 delete-launch-template --region <region> --launch-template-id "$id"
   done
   ```

4. Look for leftovers. Every resource that takes tags carries `thresh:deployment = <name>`, so the Resource Groups Tagging API, which costs nothing,[^tagging-price] lists the tagged resources in a Region that survived:

   ```bash
   aws resourcegroupstaggingapi get-resources \
     --tag-filters Key=thresh:deployment,Values=thresh-sandbox \
     --region <region>
   ```

   IAM roles are global, so run the same query with `--region us-east-1` as well; whether the tagging API lists them there is shown by thresh#115's tag search after its destroy. A KMS key pending deletion still appears until its waiting period ends. Untagged leftovers, such as a record you added to the hosted zone by hand, aren't listed. Remove the state bucket last, when no deployment's state remains in it.

[^kms-price]: KMS pricing, <https://aws.amazon.com/kms/pricing/>, read 2026-12-08: $1 a key a month.
[^kms-pending]: KMS pricing, <https://aws.amazon.com/kms/pricing/>, read 2026-12-17: there is no charge for customer managed keys scheduled for deletion, unless the deletion is cancelled.
[^r53-price]: Route 53 pricing in the AWS Price List API's AmazonRoute53 offer, <https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonRoute53/20261210175529/aws-other/index.json>, read 2026-12-17: $0.50 a hosted zone a month for the first 25; standard queries $0.40 a million for the first billion a month.
[^r53-alias]: Route 53 pricing, <https://aws.amazon.com/route53/pricing/>, read 2026-12-17: alias A and AAAA records mapped to Amazon API Gateway incur no charge.
[^acm-price]: ACM pricing, <https://aws.amazon.com/certificate-manager/pricing/>, read 2026-12-17: public certificates are available at no additional charge.
[^ddb-price]: DynamoDB on-demand pricing, <https://aws.amazon.com/dynamodb/pricing/on-demand/>, read 2026-12-08, with the `us-east-1` figures from the AWS Price List API's AmazonDynamoDB offer: $0.625 a million write request units, $0.125 a million read request units, $0.25 a GB-month with 25 GB free.
[^ddb-pitr]: DynamoDB on-demand pricing, <https://aws.amazon.com/dynamodb/pricing/on-demand/>, read 2026-12-17: point-in-time recovery backups $0.20 a GB-month, charged on the table's size, in the table whose data storage is the `us-east-1` $0.25 a GB-month.
[^lambda-price]: Lambda pricing, <https://aws.amazon.com/lambda/pricing/>, read 2026-12-08, with the AWS Price List API's AWSLambda offer: $0.20 a million requests, $0.0000133334 a GB-second on Arm.
[^apigw-price]: API Gateway pricing, <https://aws.amazon.com/api-gateway/pricing/>, read 2026-12-08, with the AWS Price List API's AmazonApiGateway offer: HTTP APIs $1.00 a million requests for the first 300 million.
[^rest-price]: API Gateway pricing in the AWS Price List API's AmazonApiGateway offer, <https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonApiGateway/20261210175445/us-east-1/index.json>, read 2026-12-17: REST APIs $3.50 a million requests for the first 333 million; the pricing page, <https://aws.amazon.com/api-gateway/pricing/>, read 2026-12-17, meters a streaming response as a request for each 10 MB begun and lists no charge for custom domain names.
[^kms-sign]: KMS pricing, <https://aws.amazon.com/kms/pricing/>, read 2026-12-08: $0.15 for 10,000 requests to asymmetric keys other than RSA 2048.
[^s3-price]: S3 pricing in the AWS Price List API's AmazonS3 offer, <https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonS3/20261214230727/us-east-1/index.json>, read 2026-12-17: $0.023 a GB-month of Standard storage for the first 50 TB.
[^cwl-price]: CloudWatch pricing, <https://aws.amazon.com/cloudwatch/pricing/>, read 2026-12-08, with the AWS Price List API's AmazonCloudWatch offer: $0.03 a GB-month stored.
[^sqs-price]: SQS pricing, <https://aws.amazon.com/sqs/pricing/>, read 2026-12-08: the first million requests a month free.
[^ec2-price]: EC2 on-demand pricing, <https://aws.amazon.com/ec2/pricing/on-demand/>, read 2026-12-17 from the page's own `us-east-1` Linux price feed, <https://b0.p.awsstatic.com/pricing/2.0/meteredUnitMaps/ec2/USD/current/ec2-ondemand-without-sec-sel/US%20East%20(N.%20Virginia)/Linux/index.json>: `t4g.small` $0.0168 an hour, `c7g.large` $0.0725 an hour.
[^ebs-snapshot]: EBS pricing, <https://aws.amazon.com/ebs/pricing/>, read 2026-12-17 from the page's price feed, <https://b0.p.awsstatic.com/pricing/2.0/meteredUnitMaps/ec2/USD/current/ebs.json>, for US East (N. Virginia): snapshot storage $0.05 a GB-month.
[^imagebuilder-price]: EC2 Image Builder FAQs, <https://aws.amazon.com/image-builder/faqs/>, read 2026-12-17: Image Builder costs nothing beyond the resources it uses to build, store and share images.
[^cw-gmd]: CloudWatch pricing in the AWS Price List API's AmazonCloudWatch offer, <https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonCloudWatch/20261217171758/us-east-1/index.json>, read 2026-12-17: GetMetricData $0.01 for 1,000 metrics requested, outside the free tier.
[^budgets-price]: AWS Budgets pricing, <https://aws.amazon.com/aws-cost-management/aws-budgets/pricing/>, read 2026-12-17: budgets without actions cost nothing; the first two action-enabled budgets are free each month, then $0.10 a day each.
[^tagging-price]: Resource Groups Tagging API, <https://aws.amazon.com/about-aws/whats-new/2021/01/resource-groups-tagging-api-launches-resourcearnlist-parameter-getresources-operation/>, read 2026-12-17: tag data is retrieved at no additional charge in all AWS Regions.
