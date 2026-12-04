// Package retry decides whether a job's outcome is retried automatically,
// by its step's retry.automatic rules (pipelines/configure/retry.md).
package retry

import (
	"slices"
	"strconv"
	"strings"

	"github.com/steading-ai/thresh/internal/pipeline"
)

// Outcome is how a job ended, as the rules read it: its exit status, -1
// for a job whose agent was lost or that never ran, and its signal and
// signal reason, empty for none.
type Outcome struct {
	ExitStatus   string
	Signal       string
	SignalReason string
}

// Decision is what the rules decide of an outcome: a retry by rule Rule,
// or none, for Reason.
type Decision struct {
	Retry  bool
	Rule   int
	Reason string
}

// The reasons a Decision gives no retry.
const (
	NoRule     = "no retry rule matches"
	LimitSpent = "the retry rule's limit is reached"
)

// Decide applies rules to o: the first rule that matches decides, and
// retries while the retries it has made, used[i] for rule i, are fewer
// than its limit, since each rule counts its own. An outcome no rule
// matches isn't retried.
func Decide(rules []pipeline.AutomaticRetry, o Outcome, used []int) Decision {
	for i, r := range rules {
		if !Matches(r, o) {
			continue
		}
		n := 0
		if i < len(used) {
			n = used[i]
		}
		if n >= r.Limit {
			return Decision{Rule: i, Reason: LimitSpent}
		}
		return Decision{Retry: true, Rule: i}
	}
	return Decision{Rule: -1, Reason: NoRule}
}

// Matches reports whether rule r matches o: its exit status, signal and
// signal reason all do. "*" matches exit statuses 1 to 255, so neither a
// pass nor -1; it matches any signal or signal reason, or none. "none"
// matches no signal or no signal reason, and a signal matches without
// regard to case or its SIG prefix.
func Matches(r pipeline.AutomaticRetry, o Outcome) bool {
	code, err := strconv.Atoi(o.ExitStatus)
	if err != nil {
		return false
	}
	switch {
	case r.ExitStatus.Any && (code < 1 || code > 255):
		return false
	case !r.ExitStatus.Any && !slices.Contains(r.ExitStatus.Codes, code):
		return false
	}
	return match(r.Signal, o.Signal, signal) && match(r.SignalReason, o.SignalReason, strings.ToLower)
}

func match(m pipeline.Match, v string, norm func(string) string) bool {
	if m.Any {
		return true
	}
	for _, want := range m.Values {
		if strings.EqualFold(want, "none") && v == "" || v != "" && norm(want) == norm(v) {
			return true
		}
	}
	return false
}

// signal is a signal's name in lower case without its SIG prefix.
func signal(s string) string {
	return strings.TrimPrefix(strings.ToLower(s), "sig")
}
