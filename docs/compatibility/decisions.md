# Protocol decisions

Where [`open-questions.md`](open-questions.md) classes a question `decided` and no ADR or other document already decides it, the owning node writes the decision here, under a heading that is the question's ID, such as `## Q-011-06`. The section states the semantics Thresh gives the operation and names the spec that tests them. Headings follow the index's order.

## Q-007-06

`job.errors.capture` stores each report under its job, keyed by its `idempotency_key`, and answers `201` with `{"uuid": "<idempotency_key>"}`. A report whose key its job stored already answers `201` and stores nothing, so a repeat is a no-op. A job stores at most 100 reports, counted in the same transaction as each one, and a report past that answers `422`, after which the bootstrap stops sending reports for the job. Thresh never answers `404`: capture is always available. A report that isn't one is answered `400`, which the bootstrap doesn't stop on: an `idempotency_key` empty or over 128 bytes, a blank `code` or one over 255 bytes, or a blank `message` or one over 8 KiB, either with a NUL. A `timestamp` is stored in UTC. Reports are stored as the bootstrap redacted them and are never logged; the native API reads them through `job.Service.CapturedErrors`. A job token reaches only its own job, and an agent access token only the job its environment holds; anything else answers `403`. Specs: `internal/edge/jobs/self_test.go` "job.errors.capture" and `internal/store/items/jobs_self_test.go`.

## Q-007-07

`job.update` takes one attribute, `timeout`, a whole number of minutes from the job's start, from 1 to 525,600, a year, with surrounding whitespace ignored, so `echo 3 | buildkite-agent job update timeout` sets 3 minutes. It is cut to the maximum timeouts the job was acquired under, as a step's own timeout is, and moves the job's `job_timeout` deadline to the new time (`internal/domain/job` `Rearm`). It answers `200` with `{"id": "<job id>"}`. An acquired or running job takes it; any other job answers `422`, as does any other attribute or a timeout that isn't a whole number of minutes, each with a message naming what it refused. A body that isn't one JSON object of one member is `400`. Specs: `internal/edge/jobs/self_test.go` "job.update" and `test/e2e/jobs_self_test.go`.

## Q-007-10

`job.promise_failure` is always available. A running job's first promise of an exit status from 1 to 255, with a reason of at most 1 KiB, answers `204` and is stored with the job. Promising the status it promised already answers `204` again, whatever the job's state, so a retry after a lost answer succeeds; another status answers `409`; a first promise of a job that isn't running answers `422`. A status outside 1 to 255, or a longer reason, answers `400` rather than `422`, which the agent reports as a job no longer running.

The promise is a floor on the job's outcome. A finish whose exit status is 0 records the promised status instead, and so does one whose status its step's `soft_fail` allows when the promised one isn't, so a hard-failure promise outranks a soft failure; any other failing status is recorded as sent. The finish an identical replay is compared with is the one recorded. Specs: `internal/edge/jobs/self_test.go` "job.promise_failure" and `test/e2e/jobs_self_test.go`.

## Q-010-05

Uploaded steps go directly after the uploading job's top-level step, or after its group when the step is in one, and after the steps of that step's earlier uploads; `docs/dependencies.md` "Uploads" states how they chain. `replace` removes each top-level step after the uploading step that hasn't started: one whose jobs are all pending, waiting or blocked, a wait step, or a group of such steps. Earlier uploaded steps are removed by the same rule. Specs: `internal/pipeline/dag` (`Insert`), `internal/domain/build` (`Uploads`).

## Q-010-06

`pipeline.upload` answers `422` only for a request it can't store: a body that isn't JSON, a `uuid` that isn't a lower-case UUID, a `pipeline` that isn't an object, the same `uuid` with another body, or a pipeline larger than Thresh stores (4 MiB of JSON, 350 KB compressed). Everything about the pipeline itself, its parse, its steps' attributes, keys, dependencies, cycles, conditions and limits, the size of the graph it makes and of each step it stores among them, is checked when the upload is applied, and a problem makes it `rejected`, so the agent shows every problem at once in the status's `message`.

## Q-010-09

Thresh applies one job's uploads in the order it accepted them only as far as the stream delivers their records in that order; the agent sends one invocation's documents one at a time, waiting for each to be applied, so that invocation's order is kept. Two uploads from separate invocations running at once are applied in either order, each after the uploading step and after whichever was applied first.

## Q-010-10

The edge never redirects an upload: `pipeline.upload` answers `202`, a `4xx` or a `5xx`.

## Q-010-11

`message` is empty for `pending` and `applied`, and carries the reason for `rejected` and `failed`.

## Q-011-01

A meta-data write is refused with `422` when any key or value breaks one of these limits (`internal/domain/metadata`):

- a key or value that is empty or only whitespace, which the agent's own commands already refuse;
- a key longer than 1,019 bytes, which is what DynamoDB's 1,024-byte sort key leaves after the entry's `META#` prefix;
- a value longer than 102,400 bytes, the 100 KB per value that Buildkite documents;
- a key that starts with `buildkite:`, which Buildkite reserves for values it provides, except `buildkite:git:commit`, which the agent's checkout writes so that commit information reaches the server.

A key is otherwise free-form. A value is stored byte for byte, trailing newlines included, and a write replaces any value the key had. `meta-data set` stops at the `422`; `meta-data set-batch` retries it (Q-011-02). Specs: `internal/domain/metadata/metadata_test.go` "refuses a write that breaks a limit" and `internal/edge/metadata/metadata_test.go` "refuses a write over a limit with 422".

## Q-011-02

`metadata.set_batch` takes from 1 to 100 items whose keys and values come to at most 3 MiB in all, and writes them in one DynamoDB transaction, so a batch is applied entirely or not at all; 100 is the most items one transaction writes, so no batch is split. A key given more than once takes the value of its last occurrence, as if the items were set in order. A batch that breaks a limit, or holds any item that breaks one of Q-011-01's, is refused with `422` and writes nothing. The agent retries every status but `401` and `404` here, so a refused batch arrives about ten times over four minutes; each is refused the same way and none writes anything. Answering `404` instead would stop the retries but tell the agent the job doesn't exist. Specs: `internal/edge/metadata/metadata_test.go` "metadata.set_batch" and `internal/store/items/metadata_test.go` "writes a batch of the largest size".

## Q-011-03

Every meta-data operation answers `403` when its path names a job or build the credential may not reach (`docs/security.md` "Isolation") and when the job or build doesn't exist, so no answer reveals whether another build's identifier exists. `metadata.get` answers `404` only for a missing key of a build the credential may reach, a key longer than any write takes included, so `meta-data get --default` never hides a wrong ID behind its default. A path with an empty ID, such as `/jobs//data/get`, isn't in clean form, and the router answers it `404` before authentication, as it answers every such path; `meta-data get --default` then prints its default, which is the agent's behaviour whenever neither `--job` nor `--build` names anything. Specs: `internal/edge/metadata/metadata_test.go` "negative authorization".

## Q-011-05

Thresh doesn't set `BUILDKITE_METADATA_BUILD_ID`. Without it, the agent's meta-data reads name the job's own build by its job ID. A triggered build's jobs could be given it to read the build that triggered them, which `docs/security.md` "Isolation" allows; that is for the node that implements triggers to decide.

## Q-011-06

An annotation is keyed by its build, its scope and its context, and a job-scoped one by its job too, so a build annotation and a job annotation with the same context are two annotations. A create without a `context` uses `default`, the context `annotation remove` sends when it is given none, so the two address the same annotation. Thresh validates the rest and refuses a bad value with `422`, which the agent doesn't retry (`internal/domain/annotation`):

- `style` is `success`, `info`, `warning` or `error`, or omitted;
- `priority` is 1 to 10, or omitted; a new annotation without one takes 3, the agent's default, and a replace without one keeps the annotation's;
- `scope` is `build` or `job`, and an empty or omitted scope is `build`;
- a context is at most 100 characters;
- a body is at most 1 MiB (1,048,576 bytes) once decoded, the limit the agent applies before sending, and an append that would take the stored body past it is refused too, leaving the body as it was. The request carrying it is larger: the agent's JSON writes `<`, `>`, `&` and control characters as six-byte escapes, so a body near 1 MiB of them makes a request of several MiB. The edge takes requests of up to 10 MiB, but a deployment's front door has its own limit, Lambda's 6 MB for a synchronous invocation, and refuses a larger request before the edge sees it, with a `413` the agent doesn't retry.

A create with a body replaces the annotation's body, or appends to it when `append` is true, and creates the annotation when there is none. A create without a `style` keeps the style the annotation had. A create without a body changes only the style of an annotation that exists; the agent sends `priority` 3 by default, so that create leaves the priority alone. A create without a body for an annotation that doesn't exist is refused with `422`. A create answers `204`. The body is stored as the job sent it; Thresh renders no Markdown.

A job token reaches its own build's build-scoped annotations, through the ID of any job of the build, and its own job's job-scoped annotations, as `docs/security.md` "Isolation" says; any other job, or one that doesn't exist, is answered `403`. Specs: `internal/domain/annotation/annotation_test.go` and `internal/edge/annotations/annotations_test.go`.

## Q-011-07

Thresh doesn't deduplicate `annotations.create`: the request carries no idempotency key, and nothing in it tells a retry from a second append of the same text. A retried `append: true` after a lost response can therefore append its text twice. Every write is conditioned on the version it read, so concurrent appends never lose one another's text, and one that keeps losing that race is answered `503`, without writing, so the agent's retry can't apply it twice. Specs: `internal/domain/annotation/annotation_test.go` "rereads after another write" and `internal/store/items/annotations_test.go`.

## Q-011-08

`annotations.remove` answers `204` whether or not an annotation matched the context and scope, so a remove retried after a lost response reports success and `annotation remove` exits 0. A remove of a context that never existed succeeds the same way. A scope other than `build`, `job` or empty is refused with `422`, and a job the credential may not reach with `403`, as for a create. Specs: `internal/edge/annotations/annotations_test.go` "annotations.remove" and `test/e2e/annotations_test.go`.

## Q-011-09

`{step_id_or_key}` is looked up only within the caller's own build: the build of its job, or of the job its environment holds for an agent access token (`docs/security.md` "Isolation"). It is first a step ID of that build and otherwise a step key of it. A `build_id` that is absent or empty names the caller's build, and one naming any other build is answered `403`, as is a step the build doesn't have, so no answer reveals whether another build's step exists. A key that several of the build's steps share is refused with `422`, asking for the step's ID. `build.cancel` likewise reaches only the caller's own build. Specs: `internal/domain/step/step_test.go` "naming a step" and `internal/edge/steps/steps_test.go` "negative authorization".

## Q-011-10

`step.export` reads `command`, `concurrency_key`, `concurrency_limit`, `if`, `key`, `label`, `outcome`, `parallelism`, `priority`, `state`, `timeout` and `type` as text, and `agents`, `depends_on`, `env` and `notify` only with `format` `json`; `json` is the one format, and renders any attribute as JSON. With no attribute and `format` `json`, the answer is one JSON object of the step's `id`, `type`, `state`, `priority` and `parallelism` and every other attribute it sets, leaving out those it doesn't. An attribute the step doesn't set reads as empty text, and as `null` with `format` `json`. `priority` is its jobs' priority, which is the pipeline's default when the step sets none. Every refusal is `422` naming what it refused: an attribute outside the list, a list or object without `--format json`, no attribute without it, and any other format.

A step's `state` is read from its jobs' latest attempts: `finished` once every job has ended, `blocked` while one waits to be unblocked, `running` once an environment was reserved for one or one has ended, and `waiting` before that, a runnable job included. Its `outcome` is empty until it is finished, and then `passed` when every job passed or didn't run, `soft_failed` when the only failures are ones `soft_fail` allows, `errored` when a job ended without finishing, as a canceled or lost job does, and `hard_failed` otherwise. Specs: `internal/domain/step/step_test.go` "step.export".

## Q-011-11

`step.update` changes three attributes, and refuses any other with `422` naming it:

- `label` replaces the step's label, or with `append` adds the value to its end. A label is at most 4 KiB, and an update that would make it longer is refused with `422`. The API shows it on the step's jobs at once; a notification already sent isn't sent again.
- `priority` is an integer and takes no `append`. It sets the priority of the step and of every job of its latest attempts, `0` included, in place of the pipeline's default, so a later retry takes it too. A job no environment was reserved for yet is scheduled by it, a runnable job moving its place in its queue; one already reserved, provisioning or running keeps the place it was scheduled with. A retry created while the change is being written may keep the old priority, and so may the place of a job requeued from provisioning by a write that read it before the change (`internal/domain/step`).
- `notify` is a JSON list, as in `[{"slack": "#ci"}]`, replacing the step's list, or with `append` extending it; an empty value clears it. A list is at most 64 KiB of JSON, and an update past that is refused with `422`. Thresh stores it and sends no notifications.

An update answers `200` with an empty object. One that keeps losing a race with other writes to the step is answered `503`, without writing, and the agent retries it with the same `idempotency_uuid`. Specs: `internal/domain/step/step_test.go` "step.update", `internal/store/items/steps_test.go` and `test/e2e/steps_test.go`.

## Q-011-12

An update's `idempotency_uuid` is remembered for 24 hours, far longer than the agent's ten attempts five seconds apart, in a receipt written in the same transaction as the change. A receipt belongs to the calling job, or to the environment for an agent access token, so two jobs' identical UUIDs never meet. A repeat of the same change answers `200` and changes nothing, so a retried `--append` appends once; the same UUID with another step, attribute, value or `append` is refused with `422`. An update without a UUID is applied every time. Specs: `internal/domain/step/step_test.go` "applies an idempotency_uuid at most once", `internal/edge/steps/steps_test.go`, and `internal/store/items/steps_test.go` "applies an idempotency_uuid once when two retries of it race" and "writes no receipt when the change's transaction fails".

## Q-011-13

`step.cancel` answers `200` with the step's ID as `uuid`, and `build.cancel` with the build's ID, whether or not anything was left to cancel: a finished step, a finished build and one already canceling all succeed, so a retry after a lost answer succeeds too. Both cancel as the native API's cancel does (`internal/domain/cancel`): a job no agent holds is canceled at once, and one an agent holds moves to canceling, where Thresh's termination grace ends it canceled if the agent doesn't finish it in time. `force` and `force_grace_period` are accepted and change nothing, since that grace already bounds how long a canceling job lasts. The cancellation records `job <id>`, or `environment <id>` for an agent access token, as who canceled. Specs: `internal/edge/steps/steps_test.go` "step.cancel and build.cancel", `internal/store/items/steps_test.go` and `test/e2e/steps_test.go`.

## Q-012-01

A secret key is matched without regard to case: `internal/domain/secret` stores and looks up every key in upper case, so `buildkite-agent secret get deploy_key` reads `DEPLOY_KEY`, as the agent's help promises. A key has Buildkite's documented form, letters, digits and underscores, at most 255 of them, not starting with `buildkite` or `bk` in any case, and a value is non-empty UTF-8 of at most 4,096 bytes. That is what a standard Parameter Store parameter holds (<https://docs.aws.amazon.com/systems-manager/latest/userguide/parameter-store-advanced-parameters.html>), the tier `docs/security.md` chooses because it costs nothing; Buildkite documents 32 KB, so a larger secret that Buildkite would take is refused here. A write that breaks either is refused; a read of a key of any other form is answered as a missing key. Specs: `internal/domain/secret/secret_test.go`.

## Q-012-02

`secrets.get` answers a key the job may not read exactly as it answers a key that doesn't exist: `404` with the message `Secret not found or access denied`, the answer upstream's test servers give. Another job's ID, an unknown job and a malformed key get the same answer, so a job can't learn which keys exist outside its pipeline and cluster. The `404` is non-retryable, so the bootstrap fails the job at once with its setup failure, which the agent reports as exit status `-1`. A failure to read Parameter Store answers `500`, which the agent retries. Specs: `internal/edge/secrets/secrets_test.go` "negative authorization" and `test/e2e/secrets_test.go`.

## Q-012-03

The response's `key` is the key as the job asked for it, and `uuid` is the RFC 9562 name-based (version 5) UUID of the secret's Parameter Store name, so it is the same on every read of one secret and needs no storage. The agent reads neither. Specs: `internal/domain/secret/secret_test.go` "reads a job's cluster's secret by any spelling of its key".

## Q-012-04

An OIDC token follows Buildkite's documented shape, with Thresh's own issuer, the edge's `oidc_issuer` (`docs/security.md` "OIDC tokens"):

- every token carries `iss`, `sub`, `aud`, `exp`, `nbf`, `iat`, `jti`, `organization_id`, `organization_slug`, `pipeline_id`, `pipeline_slug`, `build_id`, `build_number`, `build_branch`, `build_commit`, `build_source`, `step_key` (null for a step with no key), `job_id`, `agent_id` and `runner_environment`, and `build_tag` when the build has a tag;
- `organization_id` is the RFC 9562 name-based (version 5) UUID of `urn:thresh:organization:<slug>`, because a deployment has one organization and no stored ID for it; `build_source` is how the build reached Thresh, among the values `docs/specs/012-secrets-oidc-repository-credentials.md` lists: `webhook` for a GitHub delivery's, `trigger_job` for a trigger step's child, and `api` for the native API's or any other; `runner_environment` is `self-hosted`;
- `claims` may add `cluster_id`, `cluster_name`, `queue_id`, `queue_key` and `agent_tag:NAME`, and may name a standard claim, which changes nothing;
- the default `sub` is `organization:ORG:pipeline:PIPELINE:ref:REF:commit:SHA:step:STEP_KEY`, REF being `refs/tags/TAG` for a tagged build and `refs/heads/BRANCH` otherwise; `subject_claim` may name `organization_id`, `pipeline_id`, `cluster_id`, `queue_id`, `build_id`, `job_id` or `agent_id`, whose value becomes `sub` and which the token then carries;
- `aws_session_tags` may name any claim above; each is added to the token and to `https://aws.amazon.com/tags` `principal_tags` as a one-string array, numbers in decimal and null as `""`;
- the default audience is `https://<issuer host>/<organization slug>`, and the default lifetime 5 minutes.

Specs: `internal/creds/oidc/oidc_test.go`, and `test/e2e/oidc_test.go`, which verifies a token the pinned agent requested through discovery.

## Q-012-05

`oidc.token` answers `422` with a message for every request the policy refuses: an audience neither the default nor in the pipeline's `oidc_audiences`, a negative lifetime or one over an hour, a claim or session tag the token can't carry, `agent_tag:NAME` for a tag the job's agent doesn't have, a `subject_claim` outside the immutable identifiers, and a `subject_claim` with no value for the job. A body that isn't JSON answers `400`, a job token naming another job `403`, and a job that doesn't exist `404`. All of these make the CLI exit 77 without retrying. Specs: `internal/creds/oidc/oidc_test.go` "refuses, with a message, a request the policy doesn't allow", `internal/edge/oidc/oidc_test.go`, and `test/e2e/oidc_test.go`.

## Q-013-03

A cluster has one registry, its default, named `default`. `~` and `default` both name the default registry of the cluster of the caller's pipeline, which a job token decides; the request carries nothing else that could. Any other slug answers `404` with `Cache registry not found` on every operation, which peek and retrieve report as a missing registry and the rest as a failure. The registry's `uuid` is `<clusterID>/default`. Specs: `internal/domain/cache`, `internal/edge/cache`.

## Q-013-04

`platform` is recorded with the entry and doesn't address it: peek and retrieve don't send it. The agent puts `GOOS` and `GOARCH` in a cache key with `{ agent: os }` and `{ agent: arch }` when an archive mustn't cross platforms.

## Q-013-05

An entry's scope is its registry and the caller's pipeline, never narrower: a branch reads the entries any branch of its pipeline wrote, so a pull request starts from its base branch's cache. A job reads and writes only its own pipeline's entries (`docs/security.md` "Isolation" item 4), and another pipeline's entry is a miss, never a denial. Retrieve answers `scopes` as `{"pipeline": "<slug>"}`, which the agent echoes on expire and confirm; Thresh derives the scope from the job token again and ignores the echo. No policy rule denies within a pipeline, so no attempt is `denied`. Specs: `internal/domain/cache` ("keeps pipelines apart"), `internal/edge/cache` ("isolation").

## Q-013-06

Retrieve first looks up the full key. On a miss it drops optional parts from the end, one at a time, down to the last mandatory part, and at each length takes the most recently committed unexpired entry whose target paths are the request's and whose key starts with those parts. The first length with an entry is the hit, answered with `fallback: true` and the entry's own key. A key with no mandatory part keeps at least its first part. Each length reads at most 1000 entries; one with more stops the search and answers `budget_exhausted`, and no attempt is `incomplete`. `restore_diagnostics` lists every attempt. Specs: `internal/domain/cache` ("retrieve"), `internal/store/items` (`Caches`).

## Q-013-07

Retrieve doesn't touch retention: only confirm does. An entry lives 7 days past its commit or its last confirm, and retrieve answers that time as `expires_at` and 7 as `retention_days`. The archive's lifetime is the cache bucket's: a lifecycle rule expires an archive 8 days after it was last written, the entries' 7 and a day for an upload committed late, and the agent rewrites one it restores by an exact hit when it was written over 12 hours before (`internal/infra/defs.CacheBlobs`). An entry whose archive is gone anyway is expired by the next restore that misses the archive.

## Q-013-08

Peek matches the full address exactly and doesn't honour `mandatory`, so a save whose optional parts changed still saves. Spec: `internal/domain/cache` ("matches peek exactly, never by fallback").

## Q-013-10

Each create makes a new upload, so a retried create is safe. Commit replaces whatever entry the address holds, last write winning, and marks the upload committed. A repeated commit of a committed upload answers `200` and changes nothing, even after a later save replaced the entry. An upload that is never committed is invisible and expires after 24 hours. A commit naming an unknown upload, another pipeline's, or one past those 24 hours answers `404` with `Cache upload not found`. Commit needs no `e_tags` and accepts any `stats`, which Thresh ignores. Specs: `internal/domain/cache` ("create and commit"), `internal/edge/cache`.

## Q-013-11

An address is its target paths, as a set, and its key's values, in order; expire and confirm compare those and never the `mandatory` flags. Retrieve answers every part's `mandatory` as stored, so the echo is exact anyway. Expire removes the entry when `upload_id` is empty or is the entry's, answering `existed` with whether it did; confirm refreshes retention under the same guard. Both answer `200` for an entry that is gone. Specs: `internal/domain/cache` ("expire", "confirm").
