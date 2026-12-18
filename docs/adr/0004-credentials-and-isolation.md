# ADR 0004: Credentials and isolation

Status: accepted

## Context

Thresh runs untrusted job code, one job per disposable environment, and the environment holds credentials for the control plane (R24, R25). The unmodified agent fixes much of the shape:

- it presents one bearer credential as `Authorization: Token …`;
- it registers with a registration token, which may be a job acquisition token, then uses the agent access token from registration;
- its job runner switches to the job token from acquire and exports it to job processes as `BUILDKITE_AGENT_ACCESS_TOKEN` (`docs/specs/002-authentication-and-credentials.md` "Credential terms", "Job token", "Credential matrix").

What the agent leaves open, the server decides: the job token's lifetime and reach (Q-002-04, Q-002-05, Q-011-04), which secrets a job may read (Q-012-11), and the OIDC issuer (Q-012-04). Upstream Buildkite lets a job token create, read and update meta-data, create, update and remove annotations, and upload and download artifacts for any job in the same cluster (`buildkite/docs` `pages/agent/self_hosted/tokens.md` L382-L386). Thresh has to choose its own answers, sign tokens, store secrets and give jobs AWS identity, without idle cost (R17) and with a local stand-in for every piece (R34).

## Decision

`docs/security.md` is the policy; this ADR records the decisions in it and why.

1. **Four credential kinds, each as narrow as the protocol allows.**
   - The acquisition token covers one environment and one job, and is spent once the job is acquired.
   - The agent access token covers one environment.
   - The job token covers one job attempt, until its outcome, then `finish` only until the environment is terminated.
   - A native API token carries one of `read`, `submit` and `operate`.

   Tokens carry the upstream prefixes (`bkjat_`, `bkaa_`, `bkaj_`) so the unmodified agent redacts them from job logs by prefix. They are stored only as SHA-256 hashes.
2. **Agent and job tokens are opaque and looked up on every request.** A state change revokes them with one conditional write to the credential item, and the next request sees it.
3. **The acquisition token is a signed JWT, and is also looked up.** The JWT keeps the upstream format, and lets the edge reject a forgery before it reads DynamoDB. The lookup makes it revocable and enforces single use. A repeated registration before acquire replaces the access token, because the agent retries a registration whose response was lost.
4. **A job token reaches only its own job and its own build, plus read-only access to the build that triggered it, and its own pipeline's cache entries.** That is narrower than upstream. A denial answers `403` whether or not the target exists, except where a spec requires a miss to be a `404` (cache, secrets), which a denial then answers too.
5. **One key port signs everything.** In AWS it is a KMS `ECC_NIST_P256` key (ES256); locally, a file-backed P-256 key per Compose project. The edge publishes JWKS and OpenID discovery.
6. **Secrets are SSM Parameter Store `SecureString` standard parameters**, readable by a job when they belong to its pipeline or to its queue's cluster.
7. **Workload identity is a credential endpoint backed by `AssumeRole`.** The edge serves the job's STS session to the AWS SDKs' container credential provider, authenticated by the job token. The session carries a session policy narrowed to the job and session tags naming it. Serving rather than handing over credentials follows from role chaining: sessions assumed from a Lambda last at most an hour (inferred; see `docs/security.md`), so a job longer than that needs refresh, and the SDKs refresh from a credential endpoint on their own.
8. **Authentication is the application's.** One middleware serves both API Gateway APIs, and neither API uses an authorizer. Both default `execute-api` endpoints are disabled.
9. **R24 as read here.** "Usable once for registration" means one live registration: a replay before acquire replaces it, and acquire spends the token. "While it is active" for the job token includes the `finish`-only window until termination, which R8's replay rule requires.

## Consequences

- Every authenticated request costs one consistent DynamoDB read of the credential item. A strongly consistent read of an item up to 4 KB is one read request unit, $0.125 per million on demand (<https://aws.amazon.com/dynamodb/pricing/on-demand/>), and it is what makes revocation immediate.
- A job that relied on Buildkite's cluster-wide reach, for example writing meta-data into a sibling build, fails with `403` on Thresh. The compatibility matrix (R6) notes the narrowing on each affected operation.
- `metadata.set_batch` retries `403` for about 233 s before it fails (`docs/specs/011-build-metadata-annotations-steps.md`), so a denied cross-build batch is slow to fail.
- A job's AWS credentials outlive the revocation of its job token by at most an hour, because STS sessions can't be revoked one by one. The session policy keeps that window inside the job's own resources.
- Presigned S3 URLs signed by a Lambda expire with the Lambda's session, so artifact URLs are issued short-lived and re-issued on demand.
- On EC2 every environment boots with one instance profile, the bootstrap identity, which reads only its own instance's acquisition token: its policy allows `ssm:GetParameter` on `/thresh/env/*` only where the parameter's `thresh:instance-arn` tag equals `${ec2:SourceInstanceARN}`, and the reactor tags each token with its instance's ARN once the fleet names the instance. The aws suite's `ec2scope` spec launches two instances with a deployment's profile and shows each reads its own token and is denied the other's (thresh#111). Until the tag is written no instance can read the token, so an environment retries a denied read for a while.
- Locally, Moto authorizes every STS and SSM call, so session policies and parameter policies are never evaluated (`docs/local-limitations.md`).
- Every agent-edge and native-API node carries a negative-authorization acceptance criterion, and `thresh#74` runs the negatives across every job-scoped operation.

## Alternatives rejected

- **Buildkite's cluster-wide job-token reach.** It lets any job write into any other job's meta-data, annotations and artifacts in the cluster. That is wider than R25 allows, and the upstream documentation itself recommends pulling data rather than pushing it.
- **API Gateway authorizers.** They would be a second authentication path, configured differently for the HTTP API (Lambda or JWT authorizers) and the REST API. The edge would still need the application check for token scope, and local runs would need a shim for each.
- **AWS Secrets Manager.** Each secret costs $0.40 a month (<https://aws.amazon.com/secrets-manager/pricing/>). That is idle cost per secret, which R17 forbids, and Parameter Store standard parameters cost nothing.
- **JWTs for agent and job tokens.** A self-contained token can't be revoked before its expiry without a deny-list. A deny-list is the same lookup as an opaque token's, with a larger token.
- **Cluster-wide cache sharing.** It would let a job in one pipeline write entries a job in another restores, a cross-pipeline write channel of the kind R25 rules out. Caches are scoped to the pipeline instead.
- **Instance profiles for per-job identity.** An instance profile's role session carries the role's policy, with no per-job session policy or tags. A per-job role would mean IAM churn on every job. This is **unverified** for EC2 instance profiles beyond the documented role-session model, and is recorded so.
- **Handing the environment STS credentials at boot.** Role chaining caps them at an hour, so any job longer than that would lose its credentials mid-run.
