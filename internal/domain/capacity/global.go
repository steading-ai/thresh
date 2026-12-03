// Package capacity holds the operator's limits on how many environments
// may exist at once (R11, R12).
package capacity

import (
	"fmt"
	"os"
	"strconv"
)

// GlobalLimitVar names the environment variable holding the global limit.
const GlobalLimitVar = "THRESH_GLOBAL_ENV_LIMIT"

// Global is the deployment-wide environment counter: InUse counts
// environments from their reservation until they end, and a reservation
// is refused once InUse reaches Limit (docs/data-model.md, "Reservation
// transaction").
type Global struct {
	InUse int
	Limit int
}

// GlobalLimit reads the global limit from lookup, as os.LookupEnv does.
// The limit is required (R12) and must be at least 1.
func GlobalLimit(lookup func(string) (string, bool)) (int, error) {
	if lookup == nil {
		lookup = os.LookupEnv
	}
	v, ok := lookup(GlobalLimitVar)
	if !ok || v == "" {
		return 0, fmt.Errorf("%s is required", GlobalLimitVar)
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 1 {
		return 0, fmt.Errorf("%s must be a whole number of at least 1, not %q", GlobalLimitVar, v)
	}
	return n, nil
}
