#!/usr/bin/env bash
# Builds the agent image for the host architecture from the cache that
# fetch.sh filled, with no network, and records its tag in TAG.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
# shellcheck source=/dev/null
. "$here/VERSIONS"
cache=${THRESH_CACHE_DIR:?THRESH_CACHE_DIR is not set}/agent
if [[ ! -d "$cache/$AGENT_VERSION" || ! -d "$cache/apk" ]]; then
  echo "image:agent: the cache is empty; run mise run fetch first" >&2
  exit 1
fi

hash=$(cat "$here/Dockerfile" "$here/entrypoint.sh" "$here/VERSIONS" | sha256sum | cut -c1-12)
tag="thresh-agent:$AGENT_VERSION-$hash"
docker build --network=none --pull=false \
  --build-context "agentcache=$cache" \
  --tag "$tag" "$here"
echo "$tag" >"$here/TAG"
echo "image:agent: built $tag"
