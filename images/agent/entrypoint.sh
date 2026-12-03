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
  --queue "$THRESH_QUEUE"
