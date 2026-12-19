// Package observetest holds in-memory stand-ins for observe's ports,
// shared by the domain's specs and the API handlers' specs.
package observetest

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/steading-ai/thresh/internal/domain/artifact"
	"github.com/steading-ai/thresh/internal/domain/event"
	"github.com/steading-ai/thresh/internal/domain/logs"
	"github.com/steading-ai/thresh/internal/domain/observe"
	"github.com/steading-ai/thresh/internal/domain/state"
)

// Store is an observe.Store over maps.
type Store struct {
	mu        sync.Mutex
	Jobs      map[string]observe.Job
	Builds    map[string]observe.Build
	Pipelines map[string]observe.Pipeline
	Graphs    map[string]observe.Graph
}

// Lister is an observe.Lister over a Store. It lists a pipeline's builds
// by number, newest first, and a build's jobs by ID, a page of at most
// PageLimit when it is set.
type Lister struct {
	*Store
	PageLimit int
	// Pages counts the pages listed.
	Pages int
}

// NewStore returns an empty Store.
func NewStore() *Store {
	return &Store{Jobs: map[string]observe.Job{}, Builds: map[string]observe.Build{}, Pipelines: map[string]observe.Pipeline{}, Graphs: map[string]observe.Graph{}}
}

var _ observe.Lister = (*Lister)(nil)

// Builds implements observe.Lister. Its cursor is a build's ID.
func (l *Lister) Builds(_ context.Context, pipelineID, cursor string, limit int) ([]observe.BuildEntry, bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	var all []observe.Build
	for _, b := range l.Store.Builds {
		if b.PipelineID == pipelineID {
			all = append(all, b)
		}
	}
	slices.SortFunc(all, func(a, b observe.Build) int { return cmp.Compare(b.Number, a.Number) })
	i := 0
	if cursor != "" {
		i = slices.IndexFunc(all, func(b observe.Build) bool { return b.ID == cursor }) + 1
		if i == 0 {
			return nil, false, fmt.Errorf("%w: a build cursor", observe.ErrBadCursor)
		}
	}
	n := l.limit(limit)
	var out []observe.BuildEntry
	for _, b := range all[i:min(i+n, len(all))] {
		out = append(out, observe.BuildEntry{Build: b, Cursor: b.ID})
	}
	return out, i+n < len(all), nil
}

// Jobs implements observe.Lister. Its cursor is a job's ID.
func (l *Lister) Jobs(_ context.Context, buildID, cursor string, limit int) ([]observe.JobEntry, bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	var all []observe.Job
	for _, j := range l.Store.Jobs {
		if j.BuildID == buildID {
			all = append(all, j)
		}
	}
	slices.SortFunc(all, func(a, b observe.Job) int { return cmp.Compare(a.ID, b.ID) })
	i := 0
	if cursor != "" {
		i = slices.IndexFunc(all, func(j observe.Job) bool { return j.ID == cursor }) + 1
		if i == 0 {
			return nil, false, fmt.Errorf("%w: a job cursor", observe.ErrBadCursor)
		}
	}
	n := l.limit(limit)
	var out []observe.JobEntry
	for _, j := range all[i:min(i+n, len(all))] {
		out = append(out, observe.JobEntry{Job: j, Cursor: j.ID})
	}
	return out, i+n < len(all), nil
}

func (l *Lister) limit(limit int) int {
	l.Pages++
	if l.PageLimit > 0 && l.PageLimit < limit {
		return l.PageLimit
	}
	return limit
}

// Graph implements observe.Lister.
func (l *Lister) Graph(_ context.Context, buildID string) (observe.Graph, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	g, ok := l.Graphs[buildID]
	if !ok {
		return observe.Graph{}, fmt.Errorf("graph of build %s: %w", buildID, observe.ErrNotFound)
	}
	return g, nil
}

// SetJob stores j.
func (s *Store) SetJob(j observe.Job) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.Jobs[j.ID] = j
}

// Job implements observe.Store.
func (s *Store) Job(_ context.Context, id string) (observe.Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if j, ok := s.Jobs[id]; ok {
		return j, nil
	}
	return observe.Job{}, fmt.Errorf("job %s: %w", id, observe.ErrNotFound)
}

// Build implements observe.Store.
func (s *Store) Build(_ context.Context, id string) (observe.Build, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if b, ok := s.Builds[id]; ok {
		return b, nil
	}
	return observe.Build{}, fmt.Errorf("build %s: %w", id, observe.ErrNotFound)
}

// Pipeline implements observe.Store.
func (s *Store) Pipeline(_ context.Context, id string) (observe.Pipeline, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if p, ok := s.Pipelines[id]; ok {
		return p, nil
	}
	return observe.Pipeline{}, fmt.Errorf("pipeline %s: %w", id, observe.ErrNotFound)
}

// PipelineBySlug implements observe.Store.
func (s *Store) PipelineBySlug(_ context.Context, slug string) (observe.Pipeline, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, p := range s.Pipelines {
		if p.Slug == slug {
			return p, nil
		}
	}
	return observe.Pipeline{}, fmt.Errorf("pipeline %s: %w", slug, observe.ErrNotFound)
}

// Log is one job's log, byte by byte: what has arrived, and whether it
// is compacted.
type Log struct {
	Data  []byte
	Have  []bool
	Final bool
}

// Logs is an observe.Logs over Logs. Its cursor is the offset in decimal.
type Logs struct {
	mu   sync.Mutex
	Logs map[string]*Log
}

// NewLogs returns an empty Logs.
func NewLogs() *Logs { return &Logs{Logs: map[string]*Log{}} }

// Write stores b at offset of jobID's log.
func (l *Logs) Write(jobID string, offset uint64, b []byte) {
	l.mu.Lock()
	defer l.mu.Unlock()
	lg := l.log(jobID)
	if end := offset + uint64(len(b)); end > uint64(len(lg.Data)) {
		lg.Data = append(lg.Data, make([]byte, end-uint64(len(lg.Data)))...)
		lg.Have = append(lg.Have, make([]bool, end-uint64(len(lg.Have)))...)
	}
	for i, c := range b {
		lg.Data[offset+uint64(i)], lg.Have[offset+uint64(i)] = c, true
	}
}

// Finalize marks jobID's log compacted.
func (l *Logs) Finalize(jobID string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.log(jobID).Final = true
}

func (l *Logs) log(jobID string) *Log {
	lg, ok := l.Logs[jobID]
	if !ok {
		lg = &Log{}
		l.Logs[jobID] = lg
	}
	return lg
}

// Read implements observe.Logs: limit 0 reads to the end.
func (l *Logs) Read(_ context.Context, jobID string, from, limit uint64) (logs.Page, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	lg := l.log(jobID)
	length := uint64(len(lg.Data))
	end := length
	if limit > 0 && from+limit < end {
		end = from + limit
	}
	p := logs.Page{Next: max(from, end), Length: length, Final: lg.Final}
	for i := from; i < end; i++ {
		if lg.Have[i] {
			p.Data = append(p.Data, lg.Data[i])
			continue
		}
		if n := len(p.Gaps); n > 0 && p.Gaps[n-1].End == i {
			p.Gaps[n-1].End++
		} else {
			p.Gaps = append(p.Gaps, logs.Gap{Offset: i, End: i + 1})
		}
	}
	p.Cursor = strconv.FormatUint(p.Next, 10)
	return p, nil
}

// ReadFrom implements observe.Logs.
func (l *Logs) ReadFrom(ctx context.Context, jobID, cursor string, limit uint64) (logs.Page, error) {
	from, err := strconv.ParseUint(cursor, 10, 64)
	if err != nil {
		return logs.Page{}, logs.ErrCursor
	}
	return l.Read(ctx, jobID, from, limit)
}

// Events is an observe.Events over an event.Log in memory.
type Events struct {
	*event.Log
	Store *EventStore
}

// NewEvents returns empty event logs.
func NewEvents() *Events {
	st := &EventStore{logs: map[string][]event.Event{}}
	return &Events{Log: &event.Log{Store: st}, Store: st}
}

// Record appends e to its pipeline's log, as the log's writer would.
func (e *Events) Record(ctx context.Context, ev event.Event) error {
	_, _, err := e.Append(ctx, ev.PipelineID, []event.Event{ev})
	return err
}

// EventStore is an event.Store over slices.
type EventStore struct {
	mu   sync.Mutex
	logs map[string][]event.Event
	// Gone is the sequence through which each pipeline's events expired.
	Gone map[string]uint64
}

// Last implements event.Store.
func (s *EventStore) Last(_ context.Context, pipelineID string) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return uint64(len(s.logs[pipelineID])), nil
}

// Latest implements event.Store.
func (s *EventStore) Latest(_ context.Context, pipelineID string, _ []event.Event) (map[event.Subject]state.Version, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := map[event.Subject]state.Version{}
	for _, e := range s.logs[pipelineID] {
		out[e.Subject()] = max(out[e.Subject()], e.Version)
	}
	return out, nil
}

// AppendBatch implements event.Store.
func (s *EventStore) AppendBatch(_ context.Context, last uint64, es []event.Event, _ time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	l := s.logs[es[0].PipelineID]
	if uint64(len(l)) != last {
		return event.ErrBusy
	}
	for _, o := range l {
		for _, e := range es {
			if o.Subject() == e.Subject() && o.Version >= e.Version {
				return event.ErrExists
			}
		}
	}
	s.logs[es[0].PipelineID] = append(l, es...)
	return nil
}

// After implements event.Store.
func (s *EventStore) After(_ context.Context, pipelineID string, after uint64, limit int) ([]event.Event, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []event.Event
	for _, e := range s.logs[pipelineID] {
		if e.Sequence > after && e.Sequence > s.Gone[pipelineID] && len(out) < limit {
			out = append(out, e)
		}
	}
	return out, nil
}

// Expire drops pipelineID's events through sequence.
func (s *EventStore) Expire(pipelineID string, sequence uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.Gone == nil {
		s.Gone = map[string]uint64{}
	}
	s.Gone[pipelineID] = sequence
}

// Artifacts is an observe.Artifacts and observe.Downloads over a slice.
type Artifacts struct {
	mu sync.Mutex
	As []artifact.Artifact
}

// Artifacts implements observe.Artifacts.
func (a *Artifacts) Artifacts(_ context.Context, buildID string) ([]artifact.Artifact, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	var out []artifact.Artifact
	for _, x := range a.As {
		if x.BuildID == buildID {
			out = append(out, x)
		}
	}
	return out, nil
}

// Artifact implements observe.Artifacts.
func (a *Artifacts) Artifact(ctx context.Context, buildID, id string) (artifact.Artifact, error) {
	as, _ := a.Artifacts(ctx, buildID)
	for _, x := range as {
		if x.ID == id {
			return x, nil
		}
	}
	return artifact.Artifact{}, artifact.ErrNotFound
}

// GetURL implements observe.Downloads.
func (a *Artifacts) GetURL(_ context.Context, key string) (string, error) {
	return "https://downloads.example/" + key, nil
}
