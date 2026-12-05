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

// ConfigurableDeadlines are the kinds a DeadlineVar sets: every kind but
// those whose duration is the item's own (state.TimerKind.OwnDuration).
func ConfigurableDeadlines() []state.TimerKind {
	var ks []state.TimerKind
	for _, k := range state.TimerKinds() {
		if !k.OwnDuration() {
			ks = append(ks, k)
		}
	}
	return ks
}

// DefaultDeadlines are the kinds armed even when their DeadlineVar is
// unset, with the durations docs/adr/0003-events-and-deadlines.md gives:
// those that end work nothing else ends. The termination grace ends a job
// its agent never finishes after a cancel or timeout, and terminates its
// environment (R1); a minute is longer than the pinned agent takes, by
// default, to stop a job and upload its log. The recovery kinds find an
// abandoned job or a stuck environment (R21): heartbeat loss after three
// of the edge's default 60-second heartbeat intervals, the acquire window
// after the acquisition token's default lifetime, accepted-not-started
// after two minutes, and teardown grace after five. A job no environment
// ever acquires expires 30 days after its creation, Buildkite's default
// scheduled job expiration (pipelines/configure/build_timeouts.md
// "Scheduled job expiration"), so work waiting on capacity is bounded
// (R14, R15).
var DefaultDeadlines = map[state.TimerKind]time.Duration{
	state.JobExpiryTimer:          30 * 24 * time.Hour,
	state.TerminationGraceTimer:   time.Minute,
	state.HeartbeatLossTimer:      3 * time.Minute,
	state.AcquireWindowTimer:      10 * time.Minute,
	state.AcceptedNotStartedTimer: 2 * time.Minute,
	state.TeardownGraceTimer:      5 * time.Minute,
}

// DeadlineBounds are the least and greatest durations of the kinds that
// have them: a job's expiry is from 1 minute to Buildkite's 30 days, since
// an organization may only shorten it.
var DeadlineBounds = map[state.TimerKind][2]time.Duration{
	state.JobExpiryTimer: {time.Minute, 30 * 24 * time.Hour},
}

// Deadlines reads each configurable kind's DeadlineVar through lookup,
// os.LookupEnv when nil. A kind whose variable is unset or empty takes its
// DefaultDeadlines duration, or else is absent from the result, and so
// never armed.
func Deadlines(lookup func(string) (string, bool)) (map[state.TimerKind]time.Duration, error) {
	if lookup == nil {
		lookup = os.LookupEnv
	}
	out := map[state.TimerKind]time.Duration{}
	var p problems
	for _, k := range ConfigurableDeadlines() {
		v, ok := lookup(DeadlineVar(k))
		if !ok || v == "" {
			if d, ok := DefaultDeadlines[k]; ok {
				out[k] = d
			}
			continue
		}
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 {
			p.addf("%s must be a whole number of seconds of at least 1, not %q", DeadlineVar(k), v)
			continue
		}
		d := time.Duration(n) * time.Second
		if b, ok := DeadlineBounds[k]; ok && (d < b[0] || d > b[1]) {
			p.addf("%s must be from %d to %d seconds, not %d", DeadlineVar(k), int(b[0]/time.Second), int(b[1]/time.Second), n)
			continue
		}
		out[k] = d
	}
	if err := p.err(); err != nil {
		return nil, fmt.Errorf("deadlines: %w", err)
	}
	return out, nil
}
