package capacity

import (
	"context"
	"fmt"
	"slices"
	"strings"
)

// Scope is what a counter counts for: the deployment, one queue or one
// pipeline.
type Scope string

// The scopes (docs/adr/0005-capacity-and-scheduling.md, "Limits").
const (
	ScopeGlobal   Scope = "global"
	ScopeQueue    Scope = "queue"
	ScopePipeline Scope = "pipeline"
	// ScopeShare is one pipeline's fair share of one queue
	// (docs/adr/0005-capacity-and-scheduling.md, "Fairness"), counted for
	// fairness only, never as a limit; ShareKey names one.
	ScopeShare Scope = "share"
	// ScopeSpending is the month's spending limit (R18), which a
	// reservation checks beside the counters
	// (docs/adr/0005-capacity-and-scheduling.md, "Spending").
	ScopeSpending Scope = "spending"
)

// Key names one counter: a scope and, for a queue or pipeline, its ID.
type Key struct {
	Scope Scope
	ID    string
}

func (k Key) String() string {
	if k.Scope == ScopeGlobal || k.Scope == ScopeSpending {
		return string(k.Scope)
	}
	return string(k.Scope) + " " + k.ID
}

// ShareKey names pipelineID's share of queueID.
func ShareKey(queueID, pipelineID string) Key {
	return Key{Scope: ScopeShare, ID: queueID + "/" + pipelineID}
}

// Holds are the environment counters a reservation takes for a job: the
// global one, and its queue's and its pipeline's when it has them. The
// release gives back exactly these.
func Holds(queueID, pipelineID string) []Key {
	keys := []Key{{Scope: ScopeGlobal}}
	if queueID != "" {
		keys = append(keys, Key{Scope: ScopeQueue, ID: queueID})
	}
	if pipelineID != "" {
		keys = append(keys, Key{Scope: ScopePipeline, ID: pipelineID})
	}
	return keys
}

// LimitReached is a reservation a limit refused: the job stays runnable and
// waits (R14).
type LimitReached struct {
	Key Key
}

func (e *LimitReached) Error() string {
	if e.Key.Scope == ScopeSpending {
		return "capacity: the spending limit is reached"
	}
	return fmt.Sprintf("capacity: the %s environment limit is reached", e.Key)
}

// Snapshot is the count at each counter: Environments counts environments
// from their reservation until they end, and Executing counts jobs from
// acquired until terminal (R11). ShareEnvironments and ShareRunnable count,
// for each share, its pipeline's environments in its queue that haven't
// ended and its runnable jobs there. A counter at zero may be absent.
//
// The writes maps count, for each environment counter, executing counter
// and share, the writes that have moved its counts, which a store keeps
// only on the counters as stored (Stored), for Audit.
type Snapshot struct {
	Environments      map[Key]int
	Executing         map[Key]int
	ShareEnvironments map[Key]int
	ShareRunnable     map[Key]int

	EnvironmentWrites map[Key]int
	ExecutingWrites   map[Key]int
	ShareWrites       map[Key]int
}

// Drift is a counter whose stored count differs from the one its
// environments and jobs give.
type Drift struct {
	// Counter is "environments" or "executing" for a capacity counter,
	// and "environments" or "runnable" for a share.
	Counter  string
	Key      Key
	Stored   int
	Expected int
}

func (d Drift) String() string {
	return fmt.Sprintf("%s %s: stored %d, expected %d", d.Counter, d.Key, d.Stored, d.Expected)
}

// AuditStore reads the counters as stored, and recomputes them from the
// environment and job records.
type AuditStore interface {
	Stored(ctx context.Context) (Snapshot, error)
	Recount(ctx context.Context) (Snapshot, error)
}

// Audit reports every counter whose stored count differs from its
// recount, in a stable order. Drift is a bug: releases are event-driven
// and exactly once, so a caller logs any at error level.
//
// The counters and the records are separate reads, so a write between
// them shows a difference that isn't drift. Every write that moves a
// counter's records moves the counter and its writes in one transaction,
// so Audit reads the counters again after the recount and reports only a
// counter whose writes didn't change meanwhile: no write moved its
// records between the reads. A drift whose counter traffic moved during
// the audit goes unreported until an audit no write to it overlaps.
func Audit(ctx context.Context, s AuditStore) ([]Drift, error) {
	stored, err := s.Stored(ctx)
	if err != nil {
		return nil, err
	}
	want, err := s.Recount(ctx)
	if err != nil {
		return nil, err
	}
	after, err := s.Stored(ctx)
	if err != nil {
		return nil, err
	}
	var drift []Drift
	for _, c := range []struct {
		counter             string
		stored, want        map[Key]int
		writes, writesAfter map[Key]int
	}{
		{"environments", stored.Environments, want.Environments, stored.EnvironmentWrites, after.EnvironmentWrites},
		{"executing", stored.Executing, want.Executing, stored.ExecutingWrites, after.ExecutingWrites},
		{"environments", stored.ShareEnvironments, want.ShareEnvironments, stored.ShareWrites, after.ShareWrites},
		{"runnable", stored.ShareRunnable, want.ShareRunnable, stored.ShareWrites, after.ShareWrites},
	} {
		for _, d := range diff(c.counter, c.stored, c.want) {
			if c.writes[d.Key] == c.writesAfter[d.Key] {
				drift = append(drift, d)
			}
		}
	}
	return drift, nil
}

func diff(counter string, stored, want map[Key]int) []Drift {
	var out []Drift
	for _, k := range keys(stored, want) {
		if stored[k] != want[k] {
			out = append(out, Drift{Counter: counter, Key: k, Stored: stored[k], Expected: want[k]})
		}
	}
	return out
}

func keys(maps ...map[Key]int) []Key {
	var out []Key
	for _, m := range maps {
		for k := range m {
			if !slices.Contains(out, k) {
				out = append(out, k)
			}
		}
	}
	slices.SortFunc(out, func(a, b Key) int {
		return strings.Compare(string(a.Scope)+"\x00"+a.ID, string(b.Scope)+"\x00"+b.ID)
	})
	return out
}
