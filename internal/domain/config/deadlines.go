package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/steading-ai/thresh/internal/domain/state"
)

// DeadlineVar is the variable that sets, in whole seconds, how long after
// the transition that arms it a deadline of kind k falls due. Every
// function that writes a transition reads the same variables, so a kind
// is armed and disarmed alike wherever its transitions are written.
func DeadlineVar(k state.TimerKind) string {
	return "THRESH_DEADLINE_" + strings.ToUpper(string(k)) + "_SECONDS"
}

// ConfigurableDeadlines are the kinds a DeadlineVar sets. The job timeout
// isn't one: it comes from the job's step.
func ConfigurableDeadlines() []state.TimerKind {
	var ks []state.TimerKind
	for _, k := range state.TimerKinds() {
		if k != state.JobTimeoutTimer {
			ks = append(ks, k)
		}
	}
	return ks
}

// Deadlines reads each configurable kind's DeadlineVar through lookup,
// os.LookupEnv when nil. A kind whose variable is unset or empty is
// absent from the result, and so never armed.
func Deadlines(lookup func(string) (string, bool)) (map[state.TimerKind]time.Duration, error) {
	if lookup == nil {
		lookup = os.LookupEnv
	}
	out := map[state.TimerKind]time.Duration{}
	var p problems
	for _, k := range ConfigurableDeadlines() {
		v, ok := lookup(DeadlineVar(k))
		if !ok || v == "" {
			continue
		}
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 {
			p.addf("%s must be a whole number of seconds of at least 1, not %q", DeadlineVar(k), v)
			continue
		}
		out[k] = time.Duration(n) * time.Second
	}
	if err := p.err(); err != nil {
		return nil, fmt.Errorf("deadlines: %w", err)
	}
	return out, nil
}
