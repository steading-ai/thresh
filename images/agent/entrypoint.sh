#!/bin/sh
# Starts the agent for this environment's one job, with the flags
# docs/adr/0002-execution-model.md fixes. THRESH_ENDPOINT is the edge's base
# URL; the agent API lives under /v3 on it.
#
# The acquisition token comes either as THRESH_ACQUISITION_TOKEN, or by
# reference as THRESH_BOOTSTRAP_CREDENTIAL, the name of the SSM parameter
# holding it (docs/security.md "Acquisition token"), read from
# THRESH_SSM_ENDPOINT. Backends pass the reference.
set -eu

for name in THRESH_JOB_ID THRESH_ENDPOINT THRESH_ENV_ID THRESH_QUEUE; do
  eval "value=\${$name:-}"
  if [ -z "$value" ]; then
    echo "thresh-agent: $name is not set" >&2
    exit 64
  fi
done

if [ -z "${THRESH_ACQUISITION_TOKEN:-}" ]; then
  if [ -z "${THRESH_BOOTSTRAP_CREDENTIAL:-}" ]; then
    echo "thresh-agent: THRESH_ACQUISITION_TOKEN is not set, and neither is THRESH_BOOTSTRAP_CREDENTIAL" >&2
    exit 64
  fi
  if [ -z "${THRESH_SSM_ENDPOINT:-}" ]; then
    echo "thresh-agent: THRESH_SSM_ENDPOINT is not set, so THRESH_BOOTSTRAP_CREDENTIAL can't be read" >&2
    exit 64
  fi
  # The local stack's Moto authorizes every call, but routes a request to
  # SSM only by a SigV4 credential scope, so the request carries one with
  # no signature (docs/local-limitations.md).
  scope="thresh-environment/$(date -u +%Y%m%d)/${THRESH_SSM_REGION:-us-east-1}/ssm/aws4_request"
  if ! response=$(wget -qO- \
      --header "Authorization: AWS4-HMAC-SHA256 Credential=$scope, SignedHeaders=host, Signature=unsigned" \
      --header "X-Amz-Target: AmazonSSM.GetParameter" \
      --header "Content-Type: application/x-amz-json-1.1" \
      --post-data "{\"Name\":\"$THRESH_BOOTSTRAP_CREDENTIAL\",\"WithDecryption\":true}" \
      "$THRESH_SSM_ENDPOINT/" 2>/dev/null); then
    echo "thresh-agent: can't read parameter $THRESH_BOOTSTRAP_CREDENTIAL from $THRESH_SSM_ENDPOINT" >&2
    exit 65
  fi
  # A token is a bkjat_ JWS: base64url segments joined by dots, so it holds
  # no quote or backslash to unescape.
  THRESH_ACQUISITION_TOKEN=$(printf '%s' "$response" | sed -n 's/.*"Value": *"\([^"]*\)".*/\1/p')
  unset response
  if [ -z "$THRESH_ACQUISITION_TOKEN" ]; then
    echo "thresh-agent: parameter $THRESH_BOOTSTRAP_CREDENTIAL holds no value" >&2
    exit 65
  fi
fi

# The token reaches the agent through a pipe on fd 3, which the agent reads
# once as --token fd://3, and leaves the environment before anything else
# starts. So neither tini, which becomes PID 1, nor the job the agent runs
# can find it in /proc/*/environ, /proc/*/cmdline or the drained pipe.
exec 3<<TOKEN
$THRESH_ACQUISITION_TOKEN
TOKEN
unset THRESH_ACQUISITION_TOKEN value

exec /sbin/tini -- buildkite-agent start \
  --acquire-job "$THRESH_JOB_ID" \
  --ping-mode poll-only \
  --endpoint "$THRESH_ENDPOINT/v3" \
  --token fd://3 \
  --name "thresh-$THRESH_ENV_ID" \
  --spawn 1 \
  --hooks-path /etc/buildkite-agent/hooks \
  --queue "$THRESH_QUEUE"
