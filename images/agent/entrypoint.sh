#!/bin/sh
# Starts the agent for this environment's one job, with the flags
# docs/adr/0002-execution-model.md fixes. THRESH_ENDPOINT is the edge's base
# URL; the agent API lives under /v3 on it.
set -eu

for name in THRESH_JOB_ID THRESH_ENDPOINT THRESH_ACQUISITION_TOKEN THRESH_ENV_ID THRESH_QUEUE; do
  eval "value=\${$name:-}"
  if [ -z "$value" ]; then
    echo "thresh-agent: $name is not set" >&2
    exit 64
  fi
done

# The token stays out of the environment the agent hands to the job.
token=$THRESH_ACQUISITION_TOKEN
unset THRESH_ACQUISITION_TOKEN value

exec buildkite-agent start \
  --acquire-job "$THRESH_JOB_ID" \
  --ping-mode poll-only \
  --endpoint "$THRESH_ENDPOINT/v3" \
  --token "$token" \
  --name "thresh-$THRESH_ENV_ID" \
  --spawn 1 \
  --queue "$THRESH_QUEUE"
