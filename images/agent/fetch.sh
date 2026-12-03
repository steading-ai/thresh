#!/usr/bin/env bash
# Fills the agent image's cache: the pinned agent tarballs, checked against
# VERSIONS, and the Alpine packages the image installs, fetched with the
# pinned base image so the build later needs no network.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
# shellcheck source=/dev/null
. "$here/VERSIONS"
cache=${THRESH_CACHE_DIR:?THRESH_CACHE_DIR is not set}/agent
mkdir -p "$cache/$AGENT_VERSION"

for arch in amd64 arm64; do
  name="buildkite-agent-linux-$arch-$AGENT_VERSION.tar.gz"
  case $arch in
    amd64) want=$AGENT_SHA256_AMD64 ;;
    arm64) want=$AGENT_SHA256_ARM64 ;;
  esac
  dest="$cache/$AGENT_VERSION/$name"
  if [[ ! -f "$dest" ]]; then
    tmp=$(mktemp "$cache/$AGENT_VERSION/.$name.XXXXXX")
    curl -fsSL --retry 3 -o "$tmp" "https://github.com/buildkite/agent/releases/download/v$AGENT_VERSION/$name"
    mv "$tmp" "$dest"
  fi
  if ! echo "$want  $dest" | sha256sum -c --quiet -; then
    echo "fetch: $name does not match VERSIONS; delete it and fetch again" >&2
    exit 1
  fi
done

arch=$(docker version --format '{{.Server.Arch}}')
apk_dir="$cache/apk/$arch"
rm -rf "$apk_dir"
mkdir -p "$apk_dir"
docker run --rm --platform "linux/$arch" --user "$(id -u):$(id -g)" \
  -v "$apk_dir:/out" "$BASE_IMAGE" \
  sh -c "apk fetch --no-cache --recursive --output /out $APK_PACKAGES >/dev/null"
echo "fetch: agent $AGENT_VERSION and $(ls "$apk_dir" | wc -l | tr -d ' ') Alpine packages for $arch cached in $cache"
