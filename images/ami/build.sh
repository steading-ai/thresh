#!/usr/bin/env bash
# mise run image:ami: checks offline everything the EC2 environment image's
# build uses (docs/adr/0009-packaging-and-deployment.md, "The EC2 environment
# image"): the boot script's lint and specs, the component's pins against
# images/agent/VERSIONS, and the Image Builder pipeline the environments
# module declares. The build itself runs in AWS, on an instance Image Builder
# launches, so it needs the account: docs/development.md says how to start it.
set -euo pipefail

cd "$(dirname "$0")/../.."
shellcheck images/ami/boot.sh
go tool ginkgo --label-filter=unit ./images/ami
mise run tf:check
echo "image:ami: the image's inputs check out; its build runs in AWS (docs/development.md, \"The EC2 environment image\")"
