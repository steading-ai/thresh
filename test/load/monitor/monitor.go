// Package monitor checks a load run's invariants (R36) while it runs and
// once it ends. While it runs, Sample checks every counter sample against
// the counter's limit (R11, R12) and Progress finds a job holding an
// environment that hasn't moved for too long, or a runnable one that
// hasn't while no counter was at its limit (R1, R2, R16); the first
// violation is kept, with the items that show it, for the spec to fail on. Once the run ends, Ended
// checks every job and environment ended (R1, R2), and Whole that a log
// is complete and in order (R10).
package monitor

import (
	"encoding/json"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/steading-ai/thresh/internal/domain/state"
)

// Counter is one capacity counter in a sample, as `threshctl capacity
// -watch` prints it.
type Counter struct {
	Name      string `json:"name"`
	Executing bool   `json:"executing,omitempty"`
	InUse     int    `json:"in_use"`
	Limit     int    `json:"limit,omitempty"`
}

// Sample is every counter at one time.
type Sample struct {
	At       time.Time `json:"at"`
	Counters []Counter `json:"counters"`
}

// Job is what the monitor reads of a job item.
type Job struct {
	ID      string `json:"id"`
	BuildID string `json:"build_id"`
	State   string `json:"state"`
	Version uint64 `json:"version"`
	EnvID   string `json:"env_id,omitempty"`
	RetryOf string `json:"retry_of,omitempty"`
}

// Env is what the monitor reads of an environment item.
type Env struct {
	ID    string `json:"id"`
	JobID string `json:"job_id"`
	State string `json:"state"`
}

// Global is the global environment counter's name in a sample.
const Global = "global"

// Monitor keeps the first violation it sees, and the most environments
// the global counter held. It is safe for concurrent use.
type Monitor struct {
	stuckAfter time.Duration

	mu      sync.Mutex
	first   error
	peak    int
	samples int
	// full is the last sample in which some counter held its limit.
	full  time.Time
	moved map[string]moved
}

// moved is a job's state and version, and when the monitor first saw
// them.
type moved struct {
	state   string
	version uint64
	since   time.Time
}

// New returns a monitor that reports a job stuck once its state and
// version haven't changed for stuckAfter.
func New(stuckAfter time.Duration) *Monitor {
	return &Monitor{stuckAfter: stuckAfter, moved: map[string]moved{}}
}

// Err is the first violation, or nil.
func (m *Monitor) Err() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.first
}

// Peak is the most environments the global counter held in any sample,
// and how many samples there were.
func (m *Monitor) Peak() (peak, samples int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.peak, m.samples
}

func (m *Monitor) violate(err error) {
	if m.first == nil {
		m.first = err
	}
}

// Sample checks that no counter in s holds more than its limit.
func (m *Monitor) Sample(s Sample) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.samples++
	for _, c := range s.Counters {
		if c.Name == Global && !c.Executing {
			m.peak = max(m.peak, c.InUse)
		}
		if c.Limit > 0 && c.InUse >= c.Limit {
			m.full = s.At
		}
		if c.Limit > 0 && c.InUse > c.Limit {
			m.violate(fmt.Errorf("at %s counter %s holds %d over its limit %d: %s", s.At.Format(time.RFC3339Nano), c.Name, c.InUse, c.Limit, dump(c)))
		}
	}
}

// holding are the states of a job that holds an environment, which its
// agent or a deadline moves on. A runnable job waits for capacity, as
// long as the jobs ahead of it take, so it is stuck only if it waits
// while no counter is at its limit. A job in any other state that hasn't
// ended waits for other jobs; Ended finds one that never ended.
var holding = []state.JobState{state.JobProvisioning, state.JobAcquired, state.JobRunning, state.JobCanceling, state.JobTimingOut}

// Progress checks, at at, that no job in jobs that holds an environment
// has kept its state and version for longer than the monitor allows, and
// that no runnable job has while every sample since showed each counter
// below its limit.
func (m *Monitor) Progress(at time.Time, jobs []Job) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, j := range jobs {
		runnable := state.JobState(j.State) == state.JobRunnable
		if !runnable && !slices.Contains(holding, state.JobState(j.State)) {
			delete(m.moved, j.ID)
			continue
		}
		was, ok := m.moved[j.ID]
		if !ok || was.state != j.State || was.version != j.Version {
			m.moved[j.ID] = moved{state: j.State, version: j.Version, since: at}
			continue
		}
		if runnable && (m.samples == 0 || !m.full.Before(was.since)) {
			continue
		}
		if at.Sub(was.since) > m.stuckAfter {
			m.violate(fmt.Errorf("job %s has been %s at version %d since %s: %s", j.ID, j.State, j.Version, was.since.Format(time.RFC3339), dump(j)))
		}
	}
}

func ended(j Job) bool { return state.Job.Terminal(state.JobState(j.State)) }

// Ended checks that every job ended and every environment was terminated
// or failed, and names every one that didn't.
func Ended(jobs []Job, envs []Env) error {
	var open []any
	for _, j := range jobs {
		if !ended(j) {
			open = append(open, j)
		}
	}
	for _, e := range envs {
		if !slices.Contains([]state.EnvState{state.EnvTerminated, state.EnvFailed}, state.EnvState(e.State)) {
			open = append(open, e)
		}
	}
	if len(open) > 0 {
		return fmt.Errorf("%d jobs or environments didn't end: %s", len(open), dump(open))
	}
	return nil
}

// Whole checks that job's stored log, got, is want: every byte present,
// in order. It names the first offset where they differ.
func Whole(job string, got, want []byte) error {
	n := min(len(got), len(want))
	for i := range n {
		if got[i] != want[i] {
			return fmt.Errorf("job %s's log differs at offset %d of %d", job, i, len(want))
		}
	}
	if len(got) != len(want) {
		return fmt.Errorf("job %s's log is %d bytes, not %d: it differs from offset %d", job, len(got), len(want), n)
	}
	return nil
}

func dump(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		return fmt.Sprintf("%+v", v)
	}
	return string(b)
}
