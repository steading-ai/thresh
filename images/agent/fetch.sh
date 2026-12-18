#!/usr/bin/env bash
# Fills the agent image's cache: the pinned agent tarballs, checked against
# VERSIONS, and the Alpine packages the image installs, fetched with the
# pinned base image and checked against APK.lock, so the build later needs
# no network.
#
# The Alpine packages are pinned by APK.lock. When the cache already holds
# an architecture's locked set, the fetch leaves it alone: the build needs
# nothing more. Otherwise it fetches the set the base image's repositories
# serve now. Alpine replaces a package when a patched release lands and
# drops the old file, so that set can differ from the lock; the fetch then
# fails naming what changed. Set THRESH_UPDATE_APK_LOCK=1 to accept the new
# set and rewrite the lock, then review it as docs/development.md ("When
# Alpine replaces a locked package") describes.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
# shellcheck source=/dev/null
. "$here/VERSIONS"
cache=${THRESH_CACHE_DIR:?THRESH_CACHE_DIR is not set}/agent
lock="$here/APK.lock"
mkdir -p "$cache/$AGENT_VERSION" "$cache/apk"
touch "$lock"

for arch in amd64 arm64; do
  name="buildkite-agent-linux-$arch-$AGENT_VERSION.tar.gz"
  case $arch in
    amd64) want=$AGENT_SHA256_AMD64 ;;
    arm64) want=$AGENT_SHA256_ARM64 ;;
  esac
  dest="$cache/$AGENT_VERSION/$name"
  if [[ -f "$dest" ]] && echo "$want  $dest" | sha256sum -c --quiet - >/dev/null 2>&1; then
    continue
  fi
  tmp=$(mktemp "$cache/$AGENT_VERSION/.$name.XXXXXX")
  curl -fsSL --retry 3 -o "$tmp" "https://github.com/buildkite/agent/releases/download/v$AGENT_VERSION/$name"
  if ! echo "$want  $tmp" | sha256sum -c --quiet -; then
    rm -f "$tmp"
    echo "fetch: the downloaded $name does not match VERSIONS" >&2
    exit 1
  fi
  mv "$tmp" "$dest"
done

# lock_lines prints "<arch> <sha256> <file>" for every package in dir.
lock_lines() {
  local arch=$1 dir=$2 f
  for f in "$dir"/*.apk; do
    echo "$arch $(sha256sum "$f" | cut -d' ' -f1) $(basename "$f")"
  done
}

# cached_lines prints lock_lines for arch's cached packages, or nothing.
cached_lines() {
  local arch=$1
  if compgen -G "$cache/apk/$arch/*.apk" >/dev/null; then
    lock_lines "$arch" "$cache/apk/$arch" | sort
  fi
}

host=$(docker version --format '{{.Server.Arch}}')
for arch in amd64 arm64; do
  locked=$(grep "^$arch " "$lock" | sort || true)
  if [[ -n $locked && $(cached_lines "$arch") == "$locked" && ${THRESH_UPDATE_APK_LOCK:-} != 1 ]]; then
    continue
  fi
  tmp=$(mktemp -d "$cache/apk/.$arch.XXXXXX")
  if ! docker run --rm --platform "linux/$arch" --user "$(id -u):$(id -g)" \
    -v "$tmp:/out" "$BASE_IMAGE" \
    sh -c "apk fetch --no-cache --recursive --output /out $APK_PACKAGES >/dev/null"; then
    rm -rf "$tmp"
    if [[ $arch == "$host" ]]; then
      echo "fetch: could not fetch the Alpine packages for $arch" >&2
      exit 1
    fi
    echo "fetch: skipping $arch packages: this Docker can't run $arch containers" >&2
    continue
  fi
  got=$(lock_lines "$arch" "$tmp" | sort)
  if [[ -n $locked && $got != "$locked" && ${THRESH_UPDATE_APK_LOCK:-} != 1 ]]; then
    rm -rf "$tmp"
    {
      echo "fetch: Alpine now serves different packages for $arch than APK.lock pins:"
      # diff exits 1 when the sets differ, which they do here.
      { diff <(awk '{print $3, $2}' <<<"$locked" | sort) <(awk '{print $3, $2}' <<<"$got" | sort) || true; } |
        sed -n 's/^< /  removed /p; s/^> /  added   /p'
      echo "fetch: rerun with THRESH_UPDATE_APK_LOCK=1 to accept them (docs/development.md, \"When Alpine replaces a locked package\")"
    } >&2
    exit 1
  fi
  if [[ $got != "$locked" ]]; then
    { grep -v "^$arch " "$lock" || true; echo "$got"; } | sort >"$lock.tmp"
    mv "$lock.tmp" "$lock"
    echo "fetch: wrote the $arch packages to APK.lock; review and commit it"
  fi
  rm -rf "$cache/apk/$arch"
  mv "$tmp" "$cache/apk/$arch"
done
echo "fetch: agent $AGENT_VERSION and the Alpine packages cached in $cache"
