// Package emulators holds no code. Its integration specs check that each
// local stand-in in compose.yaml does what Thresh relies on, through the
// same AWS SDK clients Thresh uses, so that an emulator that drifts from
// AWS fails a spec instead of a later feature
// (docs/adr/0007-local-emulation.md).
package emulators
