# Releasing

A release is a version tag on `main`, pushed to `github.com/steading-ai/thresh`. The `release` workflow (`.github/workflows/release.yml`) then publishes a GitHub release that holds:

- `thresh-<tag>-<os>-<arch>.tar.gz` and `threshctl-<tag>-<os>-<arch>.tar.gz`, for `linux` and `darwin` on `amd64` and `arm64`, each holding the one binary and `LICENSE.md`;
- `SHA256SUMS`, over the archives;
- a GitHub build provenance attestation for every archive, which `gh attestation verify <archive> --repo steading-ai/thresh` checks.

The binaries are built with `CGO_ENABLED=0`, so they need nothing installed beside them.

## Cutting one

1. On a branch, set `major`, `minor` and `patch` in `version.go` to the new version, and land it on `main` like any change.
2. Tag that commit and push the tag:

   ```bash
   git tag v0.1.0 main
   git push origin main v0.1.0
   ```

The workflow builds every archive from the tagged commit and fails before publishing anything when `thresh version` doesn't print exactly the tag, which happens when `version.go` names another version. A build from any other commit prints the version with its commit time and revision as build metadata.

## Installing

With mise, from the release's archives: `mise use -g github:steading-ai/thresh` installs `thresh`, choosing the archive for the platform from its name. Don't set `asset_pattern`, which turns that choice off.

Or download an archive from the release page, check it against `SHA256SUMS` or with `gh attestation verify`, and put the binary on `PATH`. `docs/mcp.md` shows how to run `thresh` as an MCP server.
