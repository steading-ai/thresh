#!/bin/bash
# Starts the agent for this instance's one job, with the flags
# docs/adr/0002-execution-model.md "Agent bootstrap" fixes, then powers the
# instance off whatever the agent did, so the environment ends with it.
# thresh-agent.service runs it once at boot, as root, and powers the
# instance off itself when the script ends some other way, killed or never
# started. The script exits with the agent's status, so the journal shows
# how the job's agent ended.
#
# The instance's user data, which its launch template sets for every
# instance of the deployment, is one KEY=VALUE line: THRESH_ENDPOINT, the
# edge's base URL (the agent API lives under /v3 on it). Other keys are
# refused. The instance's tags name its job: thresh:job-id, thresh:env-id,
# thresh:queue, and thresh:bootstrap-credential, the name of the SSM
# parameter holding the acquisition token (docs/security.md "Acquisition
# token"), which the instance profile reads once the control plane has
# tagged it for this instance. Both are read from the instance metadata
# service with an IMDSv2 session token
# (https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/configuring-instance-metadata-service.html,
# https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/work-with-tags-in-IMDS.html).
set -euo pipefail

imds=http://169.254.169.254
user=buildkite
home=/home/buildkite
# The user's runtime directory, which its linger keeps from boot
# (component.yaml), so rootless podman runs without a login session.
runtime_dir=/run/user/10001

trap 'systemctl poweroff' EXIT

fail() {
  echo "thresh-agent: $2" >&2
  exit "$1"
}

session=$(curl -sf -X PUT -H "X-aws-ec2-metadata-token-ttl-seconds: 300" "$imds/latest/api/token") ||
  fail 65 "can't open an instance metadata session"
metadata() {
  curl -sf -H "X-aws-ec2-metadata-token: $session" "$imds/latest/$1"
}
userdata=$(metadata user-data) || fail 64 "the instance has no user data"
region=$(metadata meta-data/placement/region) || fail 65 "can't read the instance's Region"

THRESH_ENDPOINT=''
while IFS= read -r line || [[ -n $line ]]; do
  [[ -z $line || $line == \#* ]] && continue
  key=${line%%=*}
  value=${line#*=}
  case $key in
    THRESH_ENDPOINT) THRESH_ENDPOINT=$value ;;
    *) fail 64 "user data names an unknown key: $key" ;;
  esac
done <<<"$userdata"
[[ -n $THRESH_ENDPOINT ]] || fail 64 "user data doesn't set THRESH_ENDPOINT"

tag() {
  local value
  value=$(metadata "meta-data/tags/instance/$1") && [[ -n $value ]] || fail 64 "the instance has no tag $1"
  printf '%s' "$value"
}
THRESH_JOB_ID=$(tag thresh:job-id)
THRESH_ENV_ID=$(tag thresh:env-id)
THRESH_QUEUE=$(tag thresh:queue)
THRESH_BOOTSTRAP_CREDENTIAL=$(tag thresh:bootstrap-credential)

# The token stays in this shell's unexported variable: the AWS CLI prints
# it to a pipe, and it reaches the agent through a pipe on fd 3, which the
# agent reads once as --token fd://3.
# The control plane tags the parameter for this instance once the fleet
# names it, so the first reads may be refused: it tries 18 times, 5
# seconds apart.
token=''
for ((attempt = 1; attempt <= 18; attempt++)); do
  if token=$(aws ssm get-parameter --region "$region" --name "$THRESH_BOOTSTRAP_CREDENTIAL" \
    --with-decryption --query Parameter.Value --output text); then
    break
  fi
  ((attempt < 18)) || fail 65 "can't read parameter $THRESH_BOOTSTRAP_CREDENTIAL"
  sleep 5
done
[[ -n $token && $token != None ]] || fail 65 "parameter $THRESH_BOOTSTRAP_CREDENTIAL holds no value"
exec 3< <(printf '%s\n' "$token")
unset token

# The agent runs as the job user, in an environment holding only
# what it needs, so a job finds neither the token nor this script's
# variables in its environment.
status=0
runuser -u "$user" -- env -i \
  HOME="$home" \
  PATH=/usr/local/bin:/usr/bin:/bin \
  BUILDKITE_BUILD_PATH="$home/builds" \
  XDG_RUNTIME_DIR="$runtime_dir" \
  buildkite-agent start \
  --acquire-job "$THRESH_JOB_ID" \
  --ping-mode poll-only \
  --endpoint "${THRESH_ENDPOINT%/}/v3" \
  --token fd://3 \
  --name "thresh-$THRESH_ENV_ID" \
  --spawn 1 \
  --hooks-path /etc/buildkite-agent/hooks \
  --queue "$THRESH_QUEUE" || status=$?
echo "thresh-agent: the agent exited $status; powering off" >&2
exit "$status"
