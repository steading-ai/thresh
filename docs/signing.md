# Signing images from a job

This guide shows how a job signs and attests a container image with cosign and an AWS KMS key, and how anyone verifies the result with the key's public key. The job reaches the key through workload identity, so no credential is stored in a pipeline, a secret or the environment image.

## What you need

- **A KMS key for signing.** An asymmetric key with key spec `ECC_NIST_P256` and key usage `SIGN_VERIFY`, which cosign uses as ECDSA P-256 with SHA-256. Thresh doesn't create it: it belongs to the account, beside the deployment.
- **A job-runner role that may use it.** Workload identity narrows a deployment's job-runner role to one job per session (`docs/security.md`, "Workload identity"). Grant the role `kms:Sign`, `kms:GetPublicKey` and `kms:DescribeKey` on the key, conditioned on the session tag `thresh:pipeline`, which carries the pipeline's slug, so that only the pipelines you name may sign:

  ```json
  {
    "Effect": "Allow",
    "Action": ["kms:Sign", "kms:GetPublicKey", "kms:DescribeKey"],
    "Resource": "<key ARN>",
    "Condition": {"StringEquals": {"aws:PrincipalTag/thresh:pipeline": ["<pipeline slug>"]}}
  }
  ```

  The session policy narrows only Thresh's own buckets and parameters and leaves every other resource to the role, so a grant on the role reaches the job.
- **A queue with workload identity.** The queue the signing step runs on sets `workload_identity: true` in its template. A job on any other queue gets no workload credentials: on an EC2 environment its SDK falls back to the instance's bootstrap identity, which may not use the key, so cosign is refused.
- **cosign** in the job. `mise.toml` pins the version Thresh checks, and `mise.lock` records each platform's release URL and SHA-256.

## Sign and attest

Sign by digest, never by tag, so the signature names the bytes that were built. In this step from a `pipeline.yml` that `buildkite-agent pipeline upload` uploads, earlier commands of the step set `IMAGE` to the image's name and `DIGEST` to the digest its push reported, and `provenance.json` is the predicate the build wrote. The key's reference is `awskms:///` followed by its ARN, an alias ARN, or `alias/<name>` (sigstore's [AWS KMS reference formats](https://github.com/sigstore/sigstore/blob/main/pkg/signature/kms/aws/client.go)). cosign finds the job's credentials through the AWS SDK's default chain, which reads the `AWS_CONTAINER_CREDENTIALS_FULL_URI` and `AWS_CONTAINER_AUTHORIZATION_TOKEN` the job's environment sets; set `AWS_REGION` to the key's Region.

```yaml
steps:
  - label: sign
    agents:
      queue: release
    env:
      AWS_REGION: us-east-1
      SIGNING_KEY: awskms:///arn:aws:kms:us-east-1:111122223333:alias/image-signing
    command: |
      cosign sign --yes --key "$$SIGNING_KEY" "$$IMAGE@$$DIGEST"
      cosign attest --yes --key "$$SIGNING_KEY" --type slsaprovenance --predicate provenance.json "$$IMAGE@$$DIGEST"
```

The doubled `$$` keeps `buildkite-agent pipeline upload`'s interpolation from replacing the variables when it uploads the file, so the step's shell does. A pipeline submitted through Thresh's API, `SubmitBuild`'s `pipeline_yaml`, isn't interpolated, so there write `$` once ([environment variables](https://buildkite.com/docs/pipelines/configure/environment-variables)).

By default cosign 3 also records each signature in Sigstore's public transparency log, Rekor, which suits a public image. To keep a signature out of every log, give `--signing-config` a config with no services, which `cosign signing-config create --out no-tlog.json` writes without the network; a verifier then passes `--insecure-ignore-tlog=true`.

## Verify

Export the public key once, with any identity allowed `kms:GetPublicKey`, and publish it beside the images:

```bash
cosign public-key --key awskms:///arn:aws:kms:us-east-1:111122223333:alias/image-signing > cosign.pub
```

Verification needs only that file, no AWS access:

```bash
cosign verify --key cosign.pub ghcr.io/example/image@sha256:<digest>
cosign verify-attestation --key cosign.pub --type slsaprovenance ghcr.io/example/image@sha256:<digest>
```

## How Thresh checks this

`test/aws/signing_test.go`, labelled `aws` and `signing`, runs the commands above in jobs on EC2 environments of a deployment (`docs/development.md`, "AWS"). One job, on a queue with workload identity, signs and attests a throwaway image in a registry of its own and verifies both with the public key; the same job on a queue without workload identity fails. The local stack can't run it: Moto's KMS signs a digest as if it were the message (`docs/local-limitations.md`, "KMS signing").
