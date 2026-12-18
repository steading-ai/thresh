#!/usr/bin/env bash
# mise run tf:check (ADR 0009, "Offline validation"): formats, initialises,
# validates, tests and lints the module and the sandbox's and prod's configurations from
# what fetch.sh cached, with no network and no AWS credentials.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
# shellcheck source=/dev/null
. "$here/VERSIONS"
cache=${THRESH_CACHE_DIR:?THRESH_CACHE_DIR is not set}
mirror="$cache/tofu/providers"
plugins="$cache/tflint/plugins"
if [[ ! -d "$mirror" || ! -x "$plugins/github.com/terraform-linters/tflint-ruleset-aws/$AWS_RULESET_VERSION/tflint-ruleset-aws" ]]; then
  echo "tf:check: run mise run fetch first; $mirror or the TFLint AWS ruleset $AWS_RULESET_VERSION is missing" >&2
  exit 1
fi
if ! grep -q "version = \"$AWS_RULESET_VERSION\"" "$here/.tflint.hcl"; then
  echo "tf:check: .tflint.hcl's AWS ruleset version isn't VERSIONS' $AWS_RULESET_VERSION" >&2
  exit 1
fi

# The CLI configuration's only installation method is the mirror, so init
# installs nothing from the network (https://opentofu.org/docs/cli/config/config-file/).
config=$(mktemp)
trap 'rm -f "$config"' EXIT
printf 'provider_installation {\n  filesystem_mirror {\n    path = "%s"\n  }\n}\n' "$mirror" > "$config"
export TF_CLI_CONFIG_FILE="$config" TF_IN_AUTOMATION=1
unset AWS_PROFILE AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN

tofu fmt -check -recursive "$here"
for name in root sandbox prod; do
  dir=$here
  [[ $name == root ]] || dir="$here/$name"
  export TF_DATA_DIR="$cache/tofu/data/check-$name"
  tofu -chdir="$dir" init -backend=false -input=false -lockfile=readonly >/dev/null
  tofu -chdir="$dir" validate -no-color
done
export TF_DATA_DIR="$cache/tofu/data/check-root"
tofu -chdir="$here" test -no-color -compact-warnings

cd "$here"
TFLINT_PLUGIN_DIR="$plugins" tflint --recursive --config "$here/.tflint.hcl" --no-color

# The policies against docs/security.md (ADR 0009, "IAM").
GOWORK=off go test -count=1 . -args -ginkgo.label-filter=unit
