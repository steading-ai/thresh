// Scaffolded by the steading foundation; this file is the repository's now.
// The foundation's conformance checks, run as this repository's specs.
// RequireParallelSafe guards the specs of the suite that calls it, so a
// suite whose specs could write into their package's directory calls it
// too.
package conformance_test

import (
	. "github.com/onsi/ginkgo/v2"

	"github.com/steading-ai/workshop/foundation/specs"
)

var (
	_ = specs.RequireSpecNames(Label("unit"))
	_ = specs.RequireParallelSafe(Label("unit"))
	_ = specs.RequireDocLinks("docs", Label("unit"))
)
