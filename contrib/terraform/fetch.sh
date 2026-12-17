#!/usr/bin/env bash
# Fills the cache check.sh runs from, so mise run tf:check needs no network
# (ADR 0009, "Offline validation"): a filesystem mirror of the locked
# providers, for every platform the lock files name, and the TFLint AWS
# ruleset pinned in VERSIONS, checked against its SHA-256.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
# shellcheck source=/dev/null
. "$here/VERSIONS"
cache=${THRESH_CACHE_DIR:?THRESH_CACHE_DIR is not set}

# OpenTofu skips the signature check of a provider its registry holds no key
# for unless told otherwise (https://opentofu.org/docs/cli/plugins/signing/).
export OPENTOFU_ENFORCE_GPG_VALIDATION=true
export TF_DATA_DIR="$cache/tofu/data/fetch"
tofu -chdir="$here" init -backend=false -input=false -lockfile=readonly >/dev/null
tofu -chdir="$here" providers mirror -platform=darwin_arm64 -platform=linux_arm64 -platform=linux_amd64 "$cache/tofu/providers" >/dev/null

case "$(uname -s)" in
  Darwin) os=darwin ;;
  Linux) os=linux ;;
  *) echo "fetch: no TFLint AWS ruleset pinned for $(uname -s)" >&2; exit 1 ;;
esac
case "$(uname -m)" in
  arm64 | aarch64) arch=arm64 ;;
  x86_64) arch=amd64 ;;
  *) echo "fetch: no TFLint AWS ruleset pinned for $(uname -m)" >&2; exit 1 ;;
esac
pin="AWS_RULESET_SHA256_$(echo "${os}_$arch" | tr '[:lower:]' '[:upper:]')"
want=${!pin}
dir="$cache/tflint/plugins/github.com/terraform-linters/tflint-ruleset-aws/$AWS_RULESET_VERSION"
stamp="$dir/.sha256"
if [[ -x "$dir/tflint-ruleset-aws" && "$(cat "$stamp" 2>/dev/null)" == "$want" ]]; then
  exit 0
fi
mkdir -p "$dir"
tmp=$(mktemp -d "$cache/tflint/.ruleset.XXXXXX")
trap 'rm -rf "$tmp"' EXIT
name="tflint-ruleset-aws_${os}_$arch.zip"
curl -fsSL --retry 3 -o "$tmp/$name" "https://github.com/terraform-linters/tflint-ruleset-aws/releases/download/v$AWS_RULESET_VERSION/$name"
if ! echo "$want  $tmp/$name" | sha256sum -c --quiet -; then
  echo "fetch: the downloaded $name does not match VERSIONS" >&2
  exit 1
fi
unzip -q -o "$tmp/$name" tflint-ruleset-aws -d "$tmp"
mv "$tmp/tflint-ruleset-aws" "$dir/tflint-ruleset-aws"
echo "$want" > "$stamp"
