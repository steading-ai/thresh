// Package thresh holds the version of the Thresh module.
//
// A release commit sets the constants below to the version its tag names,
// and the release workflow refuses a tag they don't match
// (docs/releasing.md).
package thresh

import "github.com/steading-ai/workshop/version"

const (
	major = 0
	minor = 1
	patch = 3
)

// Version is the module version, such as v0.1.0, without build metadata.
// Binaries report version.MainModule(thresh.Version()).
func Version() version.Version {
	return version.Version{Major: major, Minor: minor, Patch: patch}
}
