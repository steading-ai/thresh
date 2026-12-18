#!/usr/bin/env bash
# Builds the agent image for the host architecture from the cache that
# fetch.sh filled, with no network, and records its tag in TAG. It
# compiles thresh-aws-identity from this checkout, from the module cache,
# into the image too.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
# shellcheck source=/dev/null
. "$here/VERSIONS"
cache=${THRESH_CACHE_DIR:?THRESH_CACHE_DIR is not set}/agent
arch=$(docker version --format '{{.Server.Arch}}')
apk_dir="$cache/apk/$arch"

fail() {
  echo "image:agent: $*; run mise run fetch first" >&2
  exit 1
}
[[ -f "$cache/$AGENT_VERSION/buildkite-agent-linux-$arch-$AGENT_VERSION.tar.gz" ]] ||
  fail "the agent tarball for $arch is not cached"
docker image inspect "$BASE_IMAGE" >/dev/null 2>&1 || fail "the base image is not pulled"
locked=$(grep "^$arch " "$here/APK.lock" | sort || true)
[[ -n $locked ]] || fail "APK.lock has no packages for $arch"
cached=""
if compgen -G "$apk_dir/*.apk" >/dev/null; then
  cached=$(for f in "$apk_dir"/*.apk; do
    echo "$arch $(sha256sum "$f" | cut -d' ' -f1) $(basename "$f")"
  done | sort)
fi
[[ $cached == "$locked" ]] || fail "the cached Alpine packages for $arch don't match APK.lock"

helpers=$(mktemp -d)
trap 'rm -rf "$helpers"' EXIT
(cd "$here/../.." &&
  GOWORK=off GOFLAGS=-mod=readonly GOPROXY=off CGO_ENABLED=0 GOOS=linux GOARCH="$arch" \
    go build -trimpath -buildvcs=false -o "$helpers/thresh-aws-identity" ./cmd/thresh-aws-identity)

# The tag follows the helper's bytes, which a reproducible build makes
# the same for the same source.
hash=$(for f in Dockerfile entrypoint.sh VERSIONS APK.lock ../hooks/environment; do
  printf '%s\n' "$f"
  sha256sum <"$here/$f"
done
printf 'thresh-aws-identity\n'
sha256sum <"$helpers/thresh-aws-identity")
hash=$(printf '%s' "$hash" | sha256sum | cut -c1-12)
tag="thresh-agent:$AGENT_VERSION-$hash"
docker build --network=none --pull=false \
  --build-context "agentcache=$cache" \
  --build-context "helpers=$helpers" \
  --build-context "hooks=$here/../hooks" \
  --tag "$tag" "$here"
echo "$tag" >"$here/TAG"
echo "image:agent: built $tag"
