#!/usr/bin/env bash
# The signing spec's job (signing_test.go): it signs and attests an image
# in a registry of its own with the KMS key THRESH_SIGNING_KEY names,
# through the AWS credentials workload identity serves the job, then
# verifies both with the key's public key alone (docs/signing.md).
#
# It installs cosign from COSIGN_URL, checked against COSIGN_SHA256, and
# runs the registry image REGISTRY_IMAGE in rootless podman.
set -euo pipefail

echo "full_uri=${AWS_CONTAINER_CREDENTIALS_FULL_URI:-unset}"

work=$(mktemp -d)
cd "$work"
curl -fsSL --retry 3 -o cosign "$COSIGN_URL"
echo "$COSIGN_SHA256  cosign" | sha256sum -c -
chmod +x cosign

podman run -d --rm --name signing-registry -p 127.0.0.1:5000:5000 "$REGISTRY_IMAGE" >/dev/null
trap 'podman rm -f signing-registry >/dev/null 2>&1 || true' EXIT
for _ in $(seq 30); do
  curl -fs http://127.0.0.1:5000/v2/ >/dev/null && break
  sleep 1
done

printf 'thresh signing spec, job %s\n' "$BUILDKITE_JOB_ID" >marker
printf 'FROM scratch\nCOPY marker /marker\n' >Containerfile
podman build -q -t localhost:5000/signing-spec:latest . >/dev/null
podman push -q --tls-verify=false --digestfile digest localhost:5000/signing-spec:latest
ref="localhost:5000/signing-spec@$(cat digest)"
echo "image=$ref"

# A signing config with no services: nothing goes to a transparency log
# or a timestamp authority, so a throwaway image stays out of public ones.
./cosign signing-config create --out no-tlog.json
./cosign public-key --key "$THRESH_SIGNING_KEY" >key.pub
./cosign sign --yes --signing-config no-tlog.json --allow-http-registry --key "$THRESH_SIGNING_KEY" "$ref"
printf '{"spec":"thresh signing","job":"%s"}\n' "$BUILDKITE_JOB_ID" >predicate.json
./cosign attest --yes --signing-config no-tlog.json --allow-http-registry --key "$THRESH_SIGNING_KEY" \
  --type custom --predicate predicate.json "$ref"

# Verification needs no AWS: only the public key read above.
env -u AWS_CONTAINER_CREDENTIALS_FULL_URI -u AWS_CONTAINER_AUTHORIZATION_TOKEN \
  ./cosign verify --key key.pub --insecure-ignore-tlog=true --allow-http-registry "$ref" >/dev/null
env -u AWS_CONTAINER_CREDENTIALS_FULL_URI -u AWS_CONTAINER_AUTHORIZATION_TOKEN \
  ./cosign verify-attestation --key key.pub --insecure-ignore-tlog=true --allow-http-registry --type custom "$ref" >/dev/null
printf '%s %s\n' 'signature and attestation' 'verified with the public key'
