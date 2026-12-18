#!/usr/bin/env bash
# Runs every acceptance demonstration from a clean runtime, then the checks
# that close the backlog (docs/acceptance.md), stopping at the first that
# fails. Run it as `mise run acceptance`, after `mise run fetch` and
# `mise run image:agent`; it needs no network and no AWS credentials.
set -euo pipefail

cd "$(dirname "$0")/.."

unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN AWS_PROFILE

step() { printf '\n== %s\n' "$*"; }

# leftovers prints the containers any Thresh stack or environment left.
leftovers() {
  {
    docker ps --all --quiet --filter label=thresh.run_id
    docker ps --all --quiet --filter label=com.docker.compose.project | while read -r id; do
      docker inspect --format '{{.ID}} {{index .Config.Labels "com.docker.compose.project"}}' "$id"
    done | awk '$2 ~ /^thresh-/ {print $1}'
  } | sort -u
}

step "Bringing the current development stack down"
if [[ -f .thresh/current ]]; then
  go run ./internal/tools/devstack down
fi
if [[ -n "$(leftovers)" ]]; then
  echo "acceptance: containers of an earlier Thresh stack remain; remove them first:" >&2
  leftovers | xargs docker inspect --format '{{.Name}}' >&2
  exit 1
fi

step "Demonstrations 1-5: the acceptance label, each suite on a stack of its own"
go tool devtool test --label acceptance

step "The capacity analysis's tables, from the load report the run wrote"
go run ./internal/tools/capmodel

step "Demonstration 6: the compatibility matrix and the open questions"
go tool ginkgo --label-filter=unit ./internal/compat

step "Demonstration 7: strict traceability"
go run ./internal/tools/tracereq -strict

step "Demonstrations 8 and 9: documentation and the foundation"
gk check
hk check --all

step "No container left"
if [[ -n "$(leftovers)" ]]; then
  echo "acceptance: containers remain after the run:" >&2
  leftovers | xargs docker inspect --format '{{.Name}}' >&2
  exit 1
fi

step "Accepted"
