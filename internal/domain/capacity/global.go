// Package capacity holds the operator's limits on how many environments
// may exist at once, the counters that enforce them, and the audit that
// checks those counters against the records they count (R11, R12).
//
// A reservation and its release are each one write together with the
// job and environment they move, so they are provision.Store's Reserve
// and End: a reservation succeeds, fails with a *LimitReached naming the
// limit, or fails because its job moved. Holds says which counters it
// takes.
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
