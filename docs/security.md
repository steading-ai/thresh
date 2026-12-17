# Security

Thresh runs untrusted job code in disposable environments and gives each environment credentials. This document is the policy every edge, native-API, credential and backend node implements: the threat model, the credentials, what a job may reach, the keys, the secrets and workload identity. [ADR 0004](adr/0004-credentials-and-isolation.md) records why. It serves requirements R24 to R28 in `docs/requirements.md`.

## Threat model

### Assets

- **Job state**: builds, steps, jobs, their outcomes and exit statuses.
- **Logs**: a job's output, which may contain whatever the job printed.
- **Artifacts and meta-data**, and annotations.
- **Secrets**: cluster and pipeline secrets served through `secrets.get`.
- **Signing keys**: the keys that sign acquisition tokens and OIDC tokens.
- **Capacity and spending**: the counters and ledger in `docs/data-model.md`. Exhausting them denies service to every other pipeline.

### Actors

- **Job code in one environment.** It is untrusted. It holds that job's job token (exported as `BUILDKITE_AGENT_ACCESS_TOKEN`), and it can read anything the environment holds, including the agent's process memory.
- **A compromised environment.** It holds everything the job holds plus the agent access token, the acquisition token before registration, and the environment's bootstrap identity (an EC2 instance profile reachable through the instance metadata service). That identity must read only the environment's own acquisition-token parameter, which is deleted at registration, so that after registration it reaches nothing. Whether one instance profile can be scoped per instance is unverified (see [Acquisition token](#acquisition-token)); if it can't, the EC2 backend gives each environment its own instance profile, at the cost of IAM calls per environment, rather than let one environment read another's token.
- **A native-API client**, holding one token with scope `read`, `submit` or `operate`.
- **The operator**, who deploys Thresh, issues native-API tokens and holds AWS access. The operator is trusted.

### Trust boundaries

- **The API Gateway ingress.** Every request from outside AWS arrives through the custom domain. Nothing behind it trusts a request that the application's authentication middleware has not resolved to a credential.
- **Environment to edge.** An environment is outside the control plane's trust. It reaches the control plane only through the edge, with the credentials below.
- **Control plane to AWS APIs.** Control-plane Lambdas call AWS with their execution roles. An environment's AWS calls use only the workload identity described below, never a control-plane role.

### Function permissions

Each function's execution role allows only what its code calls. The deployment epic writes the policies; these are the actions the log path and the timers need, beyond each function's DynamoDB access to the table:

- **The edge** puts and reads large log chunks: `s3:PutObject` and `s3:GetObject` on `logs/*` in the store bucket, and `s3:PutObjectTagging`, because each chunk object is written with the tag the log-chunk expiry matches (<https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObject.html>).
- **The edge** also keeps artifacts, under `artifacts/*` in the same bucket. A presigned URL acts with the permissions of the role that signed it (<https://docs.aws.amazon.com/AmazonS3/latest/userguide/using-presigned-url.html>), so the edge needs `s3:PutObject` there, for form uploads and for a multipart upload's create, part and complete calls, `s3:GetObject`, for downloads, and `s3:AbortMultipartUpload`, for an artifact whose upload failed ([Artifact URLs](#artifact-urls)).
- **The reactor, the edge and the api** keep the build graphs too large for their items (`docs/data-model.md`, "build graph"): `s3:PutObject` and `s3:GetObject` on `graphs/*` in the store bucket. A graph is written when a build is created or an upload applied, and read when a build is evaluated, changed or listed. **The timers function** reads them too, `s3:GetObject` on `graphs/*`, when a build's lifetime ends it.
- **The api** writes and deletes secrets for `OperatorService`, `ssm:PutParameter` and `ssm:DeleteParameter` on `/thresh/secrets/*`, and lists a cluster's or a pipeline's secret names before deleting it, `ssm:GetParametersByPath` on `/thresh/secrets/*`, without decrypting a value.
- **The reactor** enqueues compactions: `sqs:SendMessage` on `thresh-log-compaction`.
- **The compactor** reads chunks and writes the compacted log: `s3:GetObject` and `s3:PutObject` on `logs/*`, which a multipart upload's create, part and complete calls need, and `s3:AbortMultipartUpload`, for an upload it abandons (<https://docs.aws.amazon.com/AmazonS3/latest/userguide/mpuoverview.html>). Its event-source mapping needs `sqs:ReceiveMessage`, `sqs:DeleteMessage` and `sqs:GetQueueAttributes` on `thresh-log-compaction` (<https://docs.aws.amazon.com/lambda/latest/dg/with-sqs.html>).
- **The scheduler** arms the timer for the next spending month (`scheduler.MonthTimer`), as a schedule when it is more than 15 minutes away: `scheduler:CreateSchedule`, `scheduler:UpdateSchedule` and `iam:PassRole` for the timers role.
- **The timers' role** reads a schedule before it replaces it: `scheduler:GetSchedule`, beside `scheduler:CreateSchedule`, `scheduler:UpdateSchedule` and `scheduler:DeleteSchedule`, and `iam:PassRole` for the role a schedule's target runs as.

## Credentials

Every opaque token is its prefix followed by 32 random bytes in unpadded base64url (43 characters). The body sits inside the agent redactor's accepted alphabet and its 24-to-2,048-byte length window, so the unmodified agent redacts the token from job logs by prefix alone (`docs/specs/002-authentication-and-credentials.md` "Token formats"). Thresh stores every token only as its SHA-256 hash, in the credential item `CRED#<sha256 of token>` (`docs/data-model.md`), with its subject, scope, expiry and, once revoked, `revoked_at`.

| Credential | Format and prefix | Scope | Lifetime | Storage at rest | Revocation trigger | Operations |
|---|---|---|---|---|---|---|
| Acquisition token | `bkjat_` then a compact JWS, ES256, signed through the key port; claims `sub` (environment), `job`, `jti`, `exp` | one environment and one job | from `Provision` until the environment's boot deadline (the acquire window) | hash of the whole token; the plaintext only in the delivery parameter below, deleted at registration | the environment's agent acquires the job; the environment is `terminated` or `failed` | `agent.register` only |
| Agent access token | `bkaa_`, opaque | one environment, through its one registered agent | from registration until the environment is `terminated` or `failed` | hash | the environment is `terminated` or `failed`; a repeated registration replaces it | connect, disconnect, heartbeat, ping, acquire, the graceful-stop report; job lifecycle calls only for the environment's own job (ADR 0002) |
| Job token | `bkaj_`, opaque | one job attempt | from acquire until the job's outcome; then `finish` only, until the environment is `terminated` | hash | the job reaches an outcome (`finish` excepted); the environment is `terminated` | the job-scoped operations in [Isolation](#isolation), and the workload-identity endpoint |
| Native API token | `thr_`, opaque | one of `read`, `submit`, `operate`, and for `read` and `submit` optionally named pipelines | from issue until it is revoked, or reaches the expiry the operator may set at issue | hash | the operator revokes it; it expires | the native API procedures its scope allows (ADR 0006) |

### Acquisition token

The acquisition token is a JWT because the upstream format is one (`bkjat_`, "a JWT, up to several hundred bytes") and because the edge can reject a forged or expired token by its signature before it reads DynamoDB. It is still looked up by hash on every use, so revocation never depends on expiry.

It reaches the environment by reference, never by value, because user data, task definitions and environment listings are readable by more than the environment. The control plane writes it to an SSM Parameter Store SecureString parameter, `/thresh/env/<envID>/acquisition-token`, and the backend passes only the parameter's name (`EnvSpec.BootstrapCredential`, ADR 0002). The environment reads it with its bootstrap identity: on EC2, an instance profile whose policy allows `ssm:GetParameter` on the parameter named for its own instance (**unverified**: that the `ec2:SourceInstanceARN` policy variable can name the resource; the EC2 backend is designed, not built); locally, the Compose stack's Moto SSM, which authorizes everything. The parameter is deleted when the environment registers, and when it is torn down: the reactor deletes it on the environment's record entering `bound` and on its entering `terminated` or `failed`, and revokes the environment's tokens on the latter (`internal/adapters/acquisition`, `provision.Provisioner.Registered` and `Gone`). The edge never touches SSM, so it needs no SSM permission. The reactor's `acquisition_token_ttl_seconds`, 600 by default, sets the token's `exp`; it is configured apart from the acquire window, which no code arms yet, and must not exceed it. An environment that ends while its token is being published has it withdrawn and revoked again by `Launch`, since `Gone` may have run before the token existed.

**Registration is usable once, with one exception for a lost response.** The agent retries `register` for up to five minutes and sends no deduplication handle (`docs/specs/014-error-handling-and-reliability.md` "What a retry can replay"), so a registration whose response was lost arrives again with the same token. Until the environment's agent acquires its job, a repeated registration with the same token returns the same agent with a new access token and revokes the previous access token; at most one access token per environment is ever live. Once the job is acquired, the token is spent: registration answers `401` and the agent exits 1 (`docs/specs/002-authentication-and-credentials.md` "Registration token"). A real agent never sees this, because it registers before it acquires; only a copy of the token does.

The answers for `agent.register` are checked in this order, so each case has one answer:

1. a token that fails its signature, is expired, is unknown, or is revoked (spent by acquire, or its environment `terminated` or `failed`): `401`;
2. a valid token whose environment is `draining`, or whose job has an outcome or is not the job the token names: the `422` whose message is exactly `Job is not eligible for job acquisition registration`, so the agent exits 27 (ADR 0002);
3. otherwise, before acquire: the environment's agent, with a new access token.

This reads R24's "usable once for registration" as "yields at most one live agent registration": a replay before acquire replaces the registration rather than adding one, and the token is spent at acquire.

### Agent access token

It stays valid through `draining`, because the edge answers the draining environment's pings with `disconnect` in a `2xx` (ADR 0002), and the agent has no way to refresh a token (`docs/specs/002-authentication-and-credentials.md` "Agent access token"). It is revoked when the environment is `terminated` or `failed`.

### Job token

Thresh issues a job token on every acquire, so job code never holds the agent access token (Q-002-06). The token is valid from acquire until the job reaches an outcome. That resolves Q-002-04 for Thresh: an outcome revokes it.

**The `finish` exception.** A `finish` retried after its response was lost must still succeed (`docs/specs/014-error-handling-and-reliability.md` "What a retry can replay", Q-007-04). After the job's outcome the token is still accepted for `job.finish` on its own job, and nothing else, until the environment is `terminated`:

- a replay identical to the accepted `finish` answers `200`;
- a `finish` with a different body answers `422`;
- a first `finish` after a server-decided outcome (`canceled`, `timed_out`, `lost`) answers `422`, which the agent takes as final (`docs/specs/007-job-execution-lifecycle.md` job.finish).

The window is the teardown grace, a few seconds after an outcome (ADR 0002, ADR 0003), not the agent's whole retry budget: once the first `finish` is accepted, a replay that never arrives changes nothing, and `Terminate` ends the agent anyway. Once the environment is `terminated`, `finish` answers `401` like every other operation.

Every other job-token call after the outcome answers `401`. For `pipeline.upload`, that is the status whose remedy text tells the user to "run the upload in the job the token belongs to, while it is running" (`docs/specs/002-authentication-and-credentials.md` "Job token", `docs/specs/010-pipeline-uploads.md`).

### Native API token

The operator issues it with `OperatorService.CreateToken` (ADR 0006), with one scope, optionally an expiry, and, for a `read` or `submit` token, optionally the pipelines it is restricted to; an `operate` token is never restricted. A token carries exactly one scope, and each scope implies the ones before it: `read`, then `submit`, then `operate` (ADR 0006, R31). There is no RBAC.

Every call presents it as `Authorization: Bearer <token>`. `internal/api.Authenticate` reads the token's credential item with a strongly consistent read on every call, and nothing caches it, so a revocation applies to the next request. A `Watch` stream already open isn't checked again: it runs on until it ends, at most 14 minutes later (ADR 0006), and the client's reconnection is refused. A call with no token, or one that is unknown, expired, revoked or of another kind, fails with Connect `unauthenticated`; a call outside the token's scope fails with `permission_denied`, naming the scope it needs. Both fail before any other state is read, and both carry the reason and next step of Workshop's `rpcerror`. The kinds never cross: an agent, acquisition or job token is refused by the native API, and a native API token is refused by the edge with `401`, by prefix and by its credential item's kind. A pipeline restriction narrows `read` and `submit` to those pipelines' builds; each handler that reaches a build applies it from the token `api.PrincipalOf` returns.

`CreateToken` returns the token once. Its idempotency receipt is committed in the transaction that writes the token's items, and holds the response without the token, so a repeat of the request answers with the token's description alone and no bearer: a caller that lost the first response revokes that token and issues another. The receipt store never holds a token. Neither the token nor its hash is logged: the access log records the caller as `token:<tokenID>`, and a failed read or write of any credential, a native API token's or an agent, acquisition or job token's, reports the failure without the item's key, which holds the hash.

**The first operator token.** No token can issue the first one, so it is written out of band, straight into the table, by someone who can already write to it. Locally, `go run ./cmd/thresh-dev bootstrap-token --scopes operate` writes it into the local stack's table, through the stack's DynamoDB endpoint only, and prints it once. In AWS, the deployer does the same with their AWS credentials, which IAM on the table already trusts: a `threshctl` command, not yet built, writes the token's `TOKEN#` and `CRED#` items in one transaction, as `items.APITokens.Create` does, and prints the token once. Every later token is issued through `CreateToken` with an `operate` token.

## Isolation

A job token may reach exactly the following. Everything else is denied.

1. **Its own job.** Its lifecycle (`start`, `finish`, `job.state`, captured errors, promise failure), its log chunks, `job.update`, `pipeline.upload` into its own build, its job-scoped annotations, artifact upload to its own job, its OIDC tokens and repository credentials, and `agent stop` for its own environment's agent. `agent pause` and `agent resume` answer `403`: pause is inapplicable to an acquire-job agent (ADR 0002).
2. **Its own build.** Meta-data (get, set, exists, keys) through `builds/{id}/data/*` with its build's ID, or through `jobs/{id}/data/*` with the ID of any job of its build; build-scoped annotations; artifact search and download across the build; `step.get`, `step.update` and `step.cancel` on steps of the build; and `build.cancel` of the build. An empty `build_id` means its own build (`docs/specs/011-build-metadata-annotations-steps.md`).
3. **The build that triggered its build**, read only: that build's artifacts (search and download) and meta-data (get, exists, keys). Only the direct parent: a job that triggers a child build can't read the child's data. The edge doesn't grant this yet: it resolves identifiers only within a job's own build, so a triggered build's jobs are denied their parent build's data, though the build records its parent (`triggered_from_build_id`, `docs/data-model.md`).
4. **Its pipeline's cache scope** in the default registry of its pipeline's cluster (`docs/specs/013-cache.md`), which `~` names. The server derives every entry's scope from the job's pipeline, so a job reads and writes only entries its own pipeline's jobs wrote; entries cross builds and branches of one pipeline by design, never pipelines (`docs/compatibility/decisions.md` Q-013-05). The archives are in the cache bucket under `<pipelineID>/`, the only prefix of it a job's session reads or writes ([Workload identity](#workload-identity)), so a job on a queue without workload identity can use the registry but not the store. Listing isn't confined: the session lists the whole cache bucket, so a job can learn other pipelines' IDs and their archives' digests, though not read the archives. S3 answers a `GetObject` of a missing key `404` only to a caller allowed `ListBucket`, and `403` to any other, and the agent expires an entry only on a `404` ([S3 `GetObject`](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html)); a `GetObject` carries no `s3:prefix`, so the grant can't be narrowed to the pipeline's prefix.
5. **Secrets** its pipeline and cluster permit, under [Secrets](#secrets) (Q-012-11).

This deliberately narrows Buildkite's default, which lets a job token create, read and update meta-data, create, update and remove annotations, and upload and download artifacts for any job in the same cluster (`buildkite/docs` `pages/agent/self_hosted/tokens.md` L382-L386). It answers Q-002-05 and Q-011-04 for Thresh: another job of the same build is reachable only through build-scoped data, and other builds only through the trigger link, read only.

**Denials answer `403`, never `404`.** The edge resolves each identifier in the request only within the set the token may reach: its job, its build and the build that triggered it. An identifier that doesn't resolve there answers `403` whether or not it exists elsewhere, so a `404` never reveals whether another build's object exists. A step key or a job ID is looked up within that set, never globally. A `404` is answered only inside the policy, where the operation's spec requires it:

- `metadata.get` on a key its own build never set (`docs/specs/011-build-metadata-annotations-steps.md`);
- a cache miss on peek or retrieve, which must be a `404` with the exact message `Cache entry not found`. A cache policy denial is reported the same way, as a miss (`docs/specs/013-cache.md`).
- `secrets.get`, which answers every refusal, a key the job may not read or one that doesn't exist, another job's ID or an unknown one, with the same `404` and the message `Secret not found or access denied`, as upstream's servers do (`docs/specs/012-secrets-oidc-repository-credentials.md` "Status codes and error semantics"). That leaks nothing either, because a denial and a miss can't be told apart.
- `pipeline.upload_status` on its own job for an upload that job never made, which Thresh answers as an unknown upload; the agent treats a `404` on this poll as transient and retries it (`docs/specs/010-pipeline-uploads.md` "404 while the change is being created", Q-010-03).

One consequence is documented, not avoided: `metadata.set_batch` retries every status except `401` and `404` for about 233 s, so a denied cross-build batch fails only after that budget (`docs/specs/011-build-metadata-annotations-steps.md`, retry table).

**Every node that adds an agent-edge or native-API operation includes at least one negative-authorization acceptance criterion: a wrong credential kind, another job's token, an expired or revoked token, or an insufficient scope.** [Isolation evidence](#isolation-evidence) runs those negatives across every job-scoped operation (R25).

### Isolation evidence

`cmd/edge/isolation_integration_test.go` (`mise run test -- --label-filter='integration && isolation'` against `mise run dev:up`) runs every operation that `docs/specs/coverage-manifest.yaml` gives a `job-access-token` credential and `docs/compatibility/matrix.yaml` marks `supported`. It calls each as the pinned agent's API client does, through the stack's edge, from a job running on a synthetic agent. The targets are another job of the same build, a job of another build of the same pipeline, a job of another pipeline, and identifiers that exist nowhere. It reads the list from both files at run time, so a newly supported operation without a row fails the suite; `cmd/edge/isolation_coverage_test.go` flips one operation to `supported` in a copy of the matrix and observes that failure.

A refused row expects one status and `{"message": ...}` body, the same for a target that exists and one that doesn't, and reads the target through the domain layer before and after the attempt: its build snapshot, meta-data, annotations, artifacts, log, cache entry and pending cache upload, which must be equal. A job token naming another job's ID answers `403` on every job path, as above; a job path that decodes its body before resolving the job answers a malformed body `400` or `422` first, which says nothing of the target. Every target that exists holds what its row asks for, a secret in its pipeline, a committed cache entry and an uncommitted upload, so a refusal is the cross-reference's, never a miss.

The cross-references it asserts as permitted, each by its rule:

- rule 2, with another job of the same build: meta-data set, get, exists and keys, each read through both `jobs/{id}/data/*` and `builds/{id}/data/*`; build-scoped annotation create and remove; artifact search; `step.export`, also with no `build_id`, which names a step of the caller's own build; `step.update`, `step.cancel` and `build.cancel`. Meta-data set and batch set, annotation create and step cancel are also read back through the domain layer;
- rule 4, with another job of the same build or of another build of the same pipeline: cache peek and retrieve of that job's entry. With a job of another pipeline, cache peek and retrieve miss, commit of its pending upload answers `404` `Cache upload not found`, and expire, confirm and create act on the caller's own pipeline's scope, leaving the other pipeline's entry and upload unchanged.

`agent.stop` and `cache.registry.get` name no object, so they have no cross-reference rows; the suite reads the caller's own registry, and its own secret, to show those calls succeed. `thresh.workload_credentials` also takes a job token and names no object, and isn't in the coverage manifest, so no row covers it; [Workload identity](#workload-identity) describes it.

Every operation is also called with three credentials it doesn't accept, each changing nothing:

- a finished job's token, once its environment is terminated, against its own job: `401` and `credential is invalid, expired or revoked`, `finish` included. Before termination, the token is still accepted for `finish` alone, which `internal/edge/jobs` specifies;
- a malformed job token: the same `401`;
- an agent token of an environment that holds no job, each operation with its own expected answer: `401` `this credential kind can't call this operation` from a route that takes no agent token. A route that does take one refuses a job the environment doesn't hold as a target: `401` on `start`, `job.state`, `finish`, log chunks and `pipeline.upload`, where the agent cancels its job on a `401`; `404` on `pipeline.upload_status`, as for an unknown upload, since an agent token is outside the job token's "never `404`"; and that route's `403` elsewhere.

### Artifact URLs

An artifact's bytes move between an environment and the S3 store through URLs the edge presigns, never through the edge, and none of them carries a credential of the job's (`docs/specs/009-artifacts.md`). Each artifact is its own object, `artifacts/<buildID>/<jobID>/<artifactID>`, so a job writes only the objects its own creates named, and no more bytes than they stated: a form upload's POST policy admits exactly that key, the size and the content type the create stated, and a part URL names one part of one multipart upload of that key and signs the part's length, the share of the stated size the agent's even split gives it. A multipart object is whole only once its finish completes the upload from every part, and a finish whose upload is gone is recorded only if the object it left is the stated size. A search answers download URLs only for the finished artifacts of a build the job may read. A create for a custom destination names one the agent uploads to itself (`s3://`, `gs://`, `rt://` or an Azure Blob container), and Thresh moves none of its bytes; any other destination is refused, so no job hands a later job of its build a URL to fetch. Nothing compares a finished object's bytes with the sums the agent stated: Thresh doesn't read them, and the agent downloading a Buildkite-hosted artifact hashes it without comparing (`docs/specs/009-artifacts.md`, "artifacts.storage.download"), so a job that needs that assurance checks the sums itself, as `buildkite-agent artifact shasum` allows. Every presigned URL lasts at most an hour (`artifact_url_expiry_seconds`, which the edge refuses above 3,600), and no longer than the session of the function that signed it ([Workload identity](#workload-identity)). Until then it is a bearer credential for its one object, readable by anyone the job passes it to.

## Keys

One key port, in `internal/creds`, holds every signing key (R26):

```go
type Keys interface {
	// Sign returns an ES256 JWS signature over payload with the key keyID.
	Sign(ctx context.Context, keyID string, payload []byte) ([]byte, error)
	// PublicKeys lists every key that may have signed a live token.
	PublicKeys(ctx context.Context) ([]PublicKey, error)
}

type PublicKey struct {
	ID  string
	Key *ecdsa.PublicKey
}
```

- **In AWS**: a KMS asymmetric key with key spec `ECC_NIST_P256` and signing algorithm `ECDSA_SHA_256`, which is JWS ES256. `Sign` calls KMS `Sign`. ECC `Sign` and `Verify` share a quota of 1,000 requests per second per account and Region (<https://docs.aws.amazon.com/kms/latest/developerguide/requests-per-second.html>), and each key costs $1 a month (<https://aws.amazon.com/kms/pricing/>). Edges verify against the cached public key, never with KMS `Verify`.
- **Rotation** adds a new key, publishes both public keys, switches signing to the new one, and removes the old key after the longest-lived token it signed has expired.
- **Locally**: a file-backed provider that generates a P-256 key on first use and keeps it in the Compose project's volume, so each Compose project has its own key.

The edge serves `GET /.well-known/openid-configuration` and `GET /.well-known/jwks` at the domain root (ADR 0006), to any caller: they are the only routes no credential guards (see [Ingress authentication](#ingress-authentication)). The JWKS lists every public key the port reports, so a key rotated out of signing stays published while tokens it signed may still be live, and relying parties may cache both documents for five minutes. Locally, `keys.RotateLocal` adds a new key to the front of the key file and keeps the old ones after it; an edge signs with the new key from its next start. OIDC tokens use the same port, under [OIDC tokens](#oidc-tokens).

## Secrets

Secrets live in SSM Parameter Store as `SecureString` standard parameters, which carry no charge (<https://docs.aws.amazon.com/systems-manager/latest/userguide/parameter-store-advanced-parameters.html>), encrypted with the account's AWS-managed `aws/ssm` key. Locally they live in Moto's SSM (ADR 0007).

A secret belongs to a cluster, `/thresh/secrets/cluster/<clusterID>/<key>`, or to a pipeline, `/thresh/secrets/pipeline/<pipelineID>/<key>`. That scope is the whole of a secret's policy: `OperatorService` names a secret by its `cluster_id` or its `pipeline_slug` and its key, and a secret a single pipeline may read is that pipeline's, rather than a cluster's secret with an allow-list of pipelines. A job's read then takes at most two parameter reads and no record of who may read what. Each secret also has a record in the table, `SECRET#<kind>#<scopeID>` / `KEY#<key>`, with its creation and last write times and never its value, which `ListSecrets` reads. A write records the secret before it writes the value, and a delete removes the value before the record, so no value is readable that the list doesn't show. A write that failed between the two leaves a record the list shows without an update time: an update of the key finishes it, and so does a create when no value was written. A create writes the value with Parameter Store's create-only put, never over one, so of two concurrent creates one is refused, and a create over a value with no finished record is refused, leaving that record listed for an update to replace. A write whose record a concurrent delete removed after its value was written removes the value again and answers not found, so a race leaves a listed key without a value, never a value without a listed key. The idempotency receipt of a secret's create or update holds its response, which has no value, and an unsalted SHA-256 of the request, which does: the interceptor compares a repeat's hash with it to refuse a changed request under a reused `request_id` (`workshop/idempotency`). The hash reveals no value to a reader of the table who can't guess it, but one who can read the table can confirm a guess of a low-entropy value, so a secret's value is chosen with the entropy of a credential, and the receipt's 24-hour expiry bounds how long the hash is kept. A job may read a key from its own pipeline, or from the cluster of its queue; a pipeline key shadows a cluster key of the same name. Parameter Store limits how fast an account may read parameters (<https://docs.aws.amazon.com/general/latest/gr/ssm.html#parameter-store>); a throttled read answers `500`, which the agent retries up to three times per key before it fails the job. That is the policy Q-012-11 asks for: `secrets.get` may request any key at runtime, so a step's declared `secrets` decide what the agent fetches automatically, never what the job may read. Any key outside the policy answers as a missing key does, with `404` and the same message, whether or not it exists ("Isolation").

### Redaction

Thresh never logs a token, a secret value or a request or response body (R27):

- the structured logger drops fields on a deny-list (`authorization`, `token`, `access_token`, `secret`, `value`, `body`) before they are written;
- error values never carry a credential or a body;
- tests set sentinel values for every token and secret and assert that no captured log line contains them.

The agent's prefix-based redaction covers job logs for the `bk…_` tokens above.

## OIDC tokens

A job's token requests an OIDC token for its own job through `oidc.token` (`docs/specs/012-secrets-oidc-repository-credentials.md`), which the job trades with a relying party such as AWS STS `AssumeRoleWithWebIdentity`.

- **The issuer** is the edge's `oidc_issuer` setting: the deployment's custom domain, `https` with no port and no query, as IAM requires of a provider URL (<https://docs.aws.amazon.com/IAM/latest/UserGuide/id_roles_providers_create_oidc.html>). An issuer may have a path, which an IAM policy naming the provider must then include in its `oidc-provider` ARN (same page). An edge with no issuer set serves no OIDC route.
- **The signature** is ES256, through the key port, which IAM accepts (same page). Upstream's tokens are RS256 in its test fixture, which the agent never reads.
- **The claims** come from the job's records, read strongly consistent, never from the request, which only selects claims, the audience and the lifetime. They are the claims Buildkite documents (Q-012-04 in `docs/compatibility/decisions.md`). A claim the job has no value for is left out, and a request naming one is refused. Records are not all the control plane's own: `agent_tag:NAME` is what the agent reported at registration, and `build_branch`, which the default `sub` joins with colons, is what the build's submitter sent, so a relying party's policy should match identifiers such as `pipeline_id` rather than those.
- **The issuer setting** is checked when the edge starts. A local stack sets `oidc_insecure_issuer`, which lets the issuer be `http` and name a port.
- **The audience** is the request's, when it is the default or one of the job's pipeline's `oidc_audiences` in the operator configuration, and the default when the request names none. The default is `https://<issuer host>/<organization slug>`.
- **The lifetime** is 5 minutes by default, as Buildkite's, and at most 1 hour. A token can't be revoked, so it is kept short; a job that needs another asks again, and every request mints a new token.
- **Refusals** answer as Q-012-05 decides: `403` for another job's ID, `401` for a token whose job reached its outcome, and `422` with a message naming what the policy refused.
- **Logging** records each token's `jti`, never the token (R27).

## Workload identity

An environment obtains AWS credentials for its job through STS, scoped to that job (R28):

- **The opt-in.** Only a job on a queue whose template sets `workload_identity` gets credentials; on any other queue the acquire response names no endpoint and the endpoint answers `403`. A deployment enables it by setting the edge's `workload_role_arn` and `workload_credentials_url` together, and a job on an opted-in queue fails to start on a deployment that sets neither.
- **The role.** A deployment-configured job-runner role carries what jobs may do in AWS. Thresh narrows it per job and never widens it. It is a role of its own, never a function's, and grants nothing on Thresh's table, queues or keys: the session policy narrows only the bucket and the `/thresh/` parameters, which jobs share, and leaves everything else to the role. The deployment epic proves a denied request on each of those resources.
- **The call.** The control plane calls `AssumeRole` on the job-runner role with:
  - a session policy that limits Thresh-owned resources to the job's own S3 prefix (`jobs/<jobID>/`), its pipeline's prefix of the cache bucket (`<pipelineID>/`, read and write, never delete) and its parameters (`/thresh/jobs/<jobID>/`), and lists the whole cache bucket (see [Isolation](#isolation) item 4): it allows everything outside Thresh's two buckets and its `/thresh/` parameters, which the role alone decides, and inside them only the job's own (`internal/creds/workload`, whose golden spec fixes the policy);
  - session tags `thresh:job`, `thresh:pipeline` and `thresh:queue`, for operator policies that key on them;
  - `DurationSeconds` the smaller of 3,600 and the job's remaining timeout, and at least 900.
- **The cache store.** On an opted-in queue the acquire response also sets `BUILDKITE_AGENT_CACHE_REGISTRY` to `~` and `BUILDKITE_AGENT_CACHE_STORE_URL` to `s3://<cache bucket>/<pipelineID>`, with the edge's `cache_region`, its own region when unset, and `cache_endpoint_url` as its `region`, `endpoint` and `use_path_style` (Q-013-09), so the agent's cache commands find the prefix the session reaches through the same credentials.
- **No other identity.** A backend gives the environment no AWS identity but its bootstrap identity: no ECS task role, no static keys. The SDKs prefer `AWS_CONTAINER_CREDENTIALS_RELATIVE_URI`, static keys and profiles to the full URI, so any of them would bypass the session policy.
- **The limits** (<https://docs.aws.amazon.com/STS/latest/APIReference/API_AssumeRole.html>):
  - session policies, inline and managed together, are at most 2,048 characters of plaintext, with up to 10 managed policy ARNs;
  - at most 50 session tags;
  - `DurationSeconds` is 900 to 43,200, capped by the role's maximum session duration;
  - **role chaining caps a session at one hour**, and a request for more fails. Lambda assumes its function's execution role (<https://docs.aws.amazon.com/lambda/latest/dg/lambda-intro-execution-role.html>), so an `AssumeRole` from the control plane uses role credentials to assume another role, which is role chaining (<https://docs.aws.amazon.com/IAM/latest/UserGuide/id_roles_terms-and-concepts.html>). Neither page says so of Lambda in as many words; this is **inferred**, and the deployment epic verifies it by requesting a 2-hour session from a Lambda.
- **The quota.** STS allows 600 requests per second per account and Region, shared with other STS calls (<https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_iam-quotas.html>). Each edge Lambda instance caches a job's session in memory until 5 minutes before it expires. Sessions are never written to DynamoDB, because tokens and secrets are stored only as hashes.

**Delivery and refresh.** Because a session lasts at most an hour, a job longer than that needs fresh credentials, and so the credentials are served, not handed over. The job's environment from the acquire response sets `AWS_CONTAINER_CREDENTIALS_FULL_URI` to the edge's `GET /env/credentials` and `AWS_CONTAINER_AUTHORIZATION_TOKEN` to `Token <job token>`. The AWS SDKs' container credential provider calls the endpoint and refreshes before expiry by itself. The agent passes the acquire response's `env` to the job unless `--allowed-environment-variables` filters it (`docs/specs/006-job-acquisition.md`), so environments never set that flag without both names. The endpoint authenticates the job token like any other edge route and returns the job's current session in the provider's JSON shape. `aws-sdk-go-v2` `config` v1.32.17 accepts an `https` full URI on any host and restricts only `http` URIs to loopback and container addresses (`resolve_credentials.go`, `resolveLocalHTTPCredProvider`); other SDKs' rules are **unverified**.

Credentials end with the job: once its token is revoked the endpoint answers `401`, and the session already issued expires within the hour. Presigned S3 URLs signed with temporary credentials expire when those credentials do (<https://docs.aws.amazon.com/AmazonS3/latest/userguide/using-presigned-url.html>), so a URL the control plane signs lasts no longer than its signing Lambda's session, whatever expiry it asks for.

Locally, Moto's STS issues the credentials and accepts any policy, so no session policy is evaluated. The gateway shim also serves the endpoint over `https` on port 8443, with a certificate from a CA it keeps in the stack's `gateway-tls` volume, whose trust directory every environment mounts and names in `SSL_CERT_DIR`, because the Go SDK refuses an `http` full URI on a Compose service name. Both are in `docs/local-limitations.md`. The agent image carries `thresh-aws-identity`, which prints the ARN a job's SDK resolves, as `aws sts get-caller-identity` does, and exits 3 when there are no credentials.

## Ingress authentication

The HTTP API and the REST API (STREAM) hand every request to the same application authentication middleware; neither uses an API Gateway authorizer. The custom domain is the only public entry point: both APIs disable their default `execute-api` endpoints (<https://docs.aws.amazon.com/apigateway/latest/developerguide/http-api-disable-default-endpoint.html>, <https://docs.aws.amazon.com/apigateway/latest/developerguide/rest-api-disable-default-endpoint.html>). The middleware:

1. reads `Authorization: Token <credential>` (the agent's scheme) or `Authorization: Bearer <credential>` (native clients);
2. classifies the credential by prefix, and rejects with `401` a prefix the route does not accept;
3. hashes it and reads its credential item with a consistent read, and rejects with `401` one that is missing, expired or revoked;
4. passes the resolved subject and scope to the handler, which authorizes the operation's identifiers under [Isolation](#isolation).

The OIDC discovery document and key set under `/.well-known/` are the exception: relying parties read them with no credential, and they hold only the issuer's metadata and public keys. The router serves them without reading a credential or a body (`Router.RegisterPublic`), and serves nothing else that way.
