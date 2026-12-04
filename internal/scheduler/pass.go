package scheduler

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/steading-ai/thresh/internal/domain/capacity"
	"github.com/steading-ai/thresh/internal/domain/provision"
	"github.com/steading-ai/thresh/internal/domain/state"
)

// Queue is what a pass reads of a queue's capacity counter and the global
// one. A limit of zero is none, except the global one, which is required.
type Queue struct {
	// Rounds counts the reservations committed in the queue by passes.
	Rounds      uint64
	InUse       int
	Limit       int
	GlobalInUse int
	GlobalLimit int
	// BackoffUntil is when the queue's backend stops refusing new
	// environments; zero when it isn't refusing
	// (docs/adr/0005-capacity-and-scheduling.md, "Interplay").
	BackoffUntil time.Time
}

// Store reads and keeps the items a pass uses.
type Store interface {
	// Queue reads queue's counter and the global counter.
	Queue(ctx context.Context, queue string) (Queue, error)
	// Shares lists queue's share items, read strongly consistent.
	Shares(ctx context.Context, queue string) ([]Share, error)
	// Heads returns up to n of pipeline's runnable jobs in queue, first
	// to be served first. They come from an index that lags its writes.
	Heads(ctx context.Context, queue, pipeline string, n int) ([]Head, error)
	// PipelineFull reports whether pipeline's limit is reached.
	PipelineFull(ctx context.Context, pipeline string) (bool, error)
	// Mark records whether pipeline is eligible in queue: an eligible
	// pipeline that wasn't is marked eligible since round; an ineligible
	// one that was is marked ineligible. It changes nothing when a later
	// round served the pipeline, or its share item is gone.
	Mark(ctx context.Context, queue, pipeline string, eligible bool, round uint64) error
	// Forget deletes pipeline's share item in queue if it counts neither
	// environments nor runnable jobs.
	Forget(ctx context.Context, queue, pipeline string) error
}

// Reserver reserves an environment for a job as a round of its queue:
// provision.Provisioner.ReserveRound.
type Reserver interface {
	ReserveRound(ctx context.Context, j provision.Job, round uint64) error
}

// Scheduler runs passes.
type Scheduler struct {
	Store    Store
	Reserver Reserver
	// Aging is the aging threshold in rounds, operator configuration;
	// DefaultAging when zero.
	Aging uint64
	// Burst caps the environments one pass reserves: the backend's
	// Limits().Burst. Zero is no cap.
	Burst int
	// LagWaits is how many times, in all, a pass waits for the runnable
	// index to show a pipeline's runnable jobs before it gives up on
	// them; DefaultLagWaits when zero. The first wait is LagWait,
	// DefaultLagWait when zero, and each doubles the last.
	LagWaits int
	LagWait  time.Duration
	// Sleep waits d or until ctx ends; a timer when nil.
	Sleep func(ctx context.Context, d time.Duration) error
	// Now is the clock; time.Now when nil.
	Now func() time.Time
}

func (s *Scheduler) now() time.Time {
	if s.Now == nil {
		return time.Now()
	}
	return s.Now()
}

// The defaults for waiting on a lagging index. Five waits from 50 ms wait
// 1.55 s in all, longer than a global secondary index usually lags.
const (
	DefaultLagWaits = 5
	DefaultLagWait  = 50 * time.Millisecond
)

func (s *Scheduler) sleep(ctx context.Context, d time.Duration) error {
	if s.Sleep != nil {
		return s.Sleep(ctx, d)
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// Result is what a pass did.
type Result struct {
	// Reserved counts the environments it reserved.
	Reserved int
	// Limit is the scope of the limit that stopped it, global or the
	// queue's; empty when it stopped for another reason.
	Limit capacity.Scope
	// Capped is whether it stopped at the Burst cap.
	Capped bool
	// BackoffUntil is set when it stopped because the queue's backend is
	// refusing new environments until then.
	BackoffUntil time.Time
	// Lagging lists pipelines whose share item counts runnable jobs the
	// runnable index still didn't show once the pass had waited for it,
	// so the pass couldn't serve them.
	Lagging []string
	// Blocked is whether it ended with runnable jobs that no pipeline
	// could serve: their pipelines' limits were reached, or the index
	// didn't show them.
	Blocked bool
}

// maxMisses bounds the reservations in a row a pass may lose to a
// concurrent pass's round or to transaction conflicts before it gives up,
// so passes racing on one queue can't keep each other busy forever. A
// job another writer moved isn't a miss: the pass remembers it, so it
// can't try it again.
const maxMisses = 32

// ErrContended is returned by a pass that lost maxMisses reservations in
// a row to other writers.
var ErrContended = errors.New("scheduler: reservations kept losing to other writers")

// Pass reserves environments for queue's runnable jobs until a limit, the
// Burst cap or the backend's backoff stops it, or no pipeline is
// eligible. Each round reads the counters and share items again, so a
// pass delivered twice, or two passes at once, reserve no more than the
// limits allow (R20). While a pipeline with runnable jobs has no head the
// index shows, its head's priority is unknown, so the pass waits for the
// index before it reserves anything, LagWaits times at most: reserving
// first could serve a lower priority class than the hidden head's (R15).
// Past those waits it serves what the index shows.
func (s *Scheduler) Pass(ctx context.Context, queue string) (Result, error) {
	aging := s.Aging
	if aging == 0 {
		aging = DefaultAging
	}
	waits, wait := s.LagWaits, s.LagWait
	if waits == 0 {
		waits = DefaultLagWaits
	}
	if wait == 0 {
		wait = DefaultLagWait
	}
	p := pass{s: s, queue: queue, refused: map[string]bool{}, stale: map[string]map[version]bool{}, full: map[string]bool{}}
	var res Result
	for misses, waited := 0, 0; ; {
		res.Lagging = nil
		q, err := s.Store.Queue(ctx, queue)
		if err != nil {
			return res, err
		}
		switch {
		case q.GlobalInUse >= q.GlobalLimit:
			res.Limit = capacity.ScopeGlobal
			return res, nil
		case q.Limit > 0 && q.InUse >= q.Limit:
			res.Limit = capacity.ScopeQueue
			return res, nil
		case s.now().Before(q.BackoffUntil):
			res.BackoffUntil = q.BackoffUntil
			return res, nil
		case s.Burst > 0 && res.Reserved >= s.Burst:
			res.Capped = true
			return res, nil
		}
		cands, lagging, runnable, err := p.candidates(ctx, q.Rounds)
		if err != nil {
			return res, err
		}
		if len(lagging) > 0 && waited < waits {
			if err := s.sleep(ctx, wait<<waited); err != nil {
				return res, err
			}
			waited++
			continue
		}
		res.Lagging = lagging
		if len(cands) == 0 {
			res.Blocked = runnable
			return res, nil
		}
		round := q.Rounds + 1
		c := Order(cands, round, aging)[0]
		var reached *capacity.LimitReached
		switch err := s.Reserver.ReserveRound(ctx, c.Head.Job, round); {
		case err == nil:
			res.Reserved++
			delete(p.full, c.PipelineID)
			// The lagging index may still show the job it reserved.
			p.staleJob(c.PipelineID, c.Head.Job)
			misses = 0
			res.Lagging = nil
			continue
		case errors.As(err, &reached) && reached.Key.Scope == capacity.ScopePipeline:
			// A pipeline's limit refuses only its own jobs.
			p.refused[c.PipelineID] = true
			continue
		case errors.As(err, &reached) && reached.Key.Scope == capacity.ScopeQueue:
			res.Limit = capacity.ScopeQueue
			return res, nil
		case errors.As(err, &reached) && reached.Key.Scope == capacity.ScopeSpending:
			// The month's spending limit refuses every queue alike.
			res.Limit = capacity.ScopeSpending
			return res, nil
		case errors.Is(err, provision.ErrLimit):
			res.Limit = capacity.ScopeGlobal
			return res, nil
		case errors.Is(err, provision.ErrStale):
			// Another writer moved the job since the index showed it: try
			// the next head.
			p.staleJob(c.PipelineID, c.Head.Job)
			continue
		case errors.Is(err, provision.ErrRound):
			// A concurrent pass served the pipeline at a later round:
			// read the rounds again.
		case errors.Is(err, provision.ErrConflict):
			// Other writers kept conflicting with the reservation: try
			// again from a fresh read.
		default:
			return res, err
		}
		if misses++; misses >= maxMisses {
			return res, fmt.Errorf("%w: queue %s after %d", ErrContended, queue, misses)
		}
	}
}

// pass is one pass's memory of what it learned between rounds.
type pass struct {
	s     *Scheduler
	queue string
	// refused holds the pipelines whose limit refused a reservation.
	refused map[string]bool
	// stale holds, by pipeline, the job versions a reservation found
	// moved on, which the lagging index may still show as heads. A job
	// that returned to runnable since has a later version, and is a head
	// again.
	stale map[string]map[version]bool
	// full caches PipelineFull for the pipelines it has read; a
	// reservation for a pipeline forgets its entry.
	full map[string]bool
}

// version is one version of a job.
type version struct {
	id string
	v  state.Version
}

func (p *pass) staleJob(pipeline string, j provision.Job) {
	if p.stale[pipeline] == nil {
		p.stale[pipeline] = map[version]bool{}
	}
	p.stale[pipeline][version{j.ID, j.Version}] = true
}

// candidates reads the queue's share items and returns the eligible
// pipelines with their heads, the pipelines whose heads the index
// doesn't show, and whether any share counts runnable jobs, marking each
// share item's eligibility as it finds it at round count rounds. A pipeline is eligible when its head
// is in the highest priority class among every pipeline's head and its
// pipeline limit isn't full. Share items that count nothing are deleted.
func (p *pass) candidates(ctx context.Context, rounds uint64) ([]Candidate, []string, bool, error) {
	shares, err := p.s.Store.Shares(ctx, p.queue)
	if err != nil {
		return nil, nil, false, err
	}
	var (
		withHead []Candidate
		lagging  []string
		idle     []Share
	)
	for _, sh := range shares {
		if sh.Runnable <= 0 {
			idle = append(idle, sh)
			continue
		}
		h, ok, err := p.head(ctx, sh.PipelineID)
		if err != nil {
			return nil, nil, false, err
		}
		if !ok {
			lagging = append(lagging, sh.PipelineID)
			idle = append(idle, sh)
			continue
		}
		withHead = append(withHead, Candidate{Share: sh, Head: h})
	}
	var top int32
	for i, c := range withHead {
		if i == 0 || c.Head.Priority > top {
			top = c.Head.Priority
		}
	}
	var eligible []Candidate
	for _, c := range withHead {
		ok := c.Head.Priority == top && !p.refused[c.PipelineID]
		if ok {
			full, err := p.pipelineFull(ctx, c.PipelineID)
			if err != nil {
				return nil, nil, false, err
			}
			ok = !full
		}
		if err := p.mark(ctx, &c.Share, ok, rounds); err != nil {
			return nil, nil, false, err
		}
		if ok {
			eligible = append(eligible, c)
		}
	}
	for _, sh := range idle {
		if err := p.mark(ctx, &sh, false, rounds); err != nil {
			return nil, nil, false, err
		}
		if sh.Runnable <= 0 && sh.Envs <= 0 {
			if err := p.s.Store.Forget(ctx, p.queue, sh.PipelineID); err != nil {
				return nil, nil, false, err
			}
		}
	}
	return eligible, lagging, len(withHead)+len(lagging) > 0, nil
}

// mark records sh's eligibility when it changed, and updates sh to match.
func (p *pass) mark(ctx context.Context, sh *Share, eligible bool, rounds uint64) error {
	if sh.Eligible == eligible {
		return nil
	}
	if err := p.s.Store.Mark(ctx, p.queue, sh.PipelineID, eligible, rounds); err != nil {
		return err
	}
	if sh.Eligible = eligible; eligible {
		sh.Since = rounds
	}
	return nil
}

// head returns pipeline's first runnable job that no reservation in this
// pass found taken.
func (p *pass) head(ctx context.Context, pipeline string) (Head, bool, error) {
	stale := p.stale[pipeline]
	heads, err := p.s.Store.Heads(ctx, p.queue, pipeline, len(stale)+1)
	if err != nil {
		return Head{}, false, err
	}
	for _, h := range heads {
		if !stale[version{h.Job.ID, h.Job.Version}] {
			return h, true, nil
		}
	}
	return Head{}, false, nil
}

func (p *pass) pipelineFull(ctx context.Context, pipeline string) (bool, error) {
	if full, ok := p.full[pipeline]; ok {
		return full, nil
	}
	full, err := p.s.Store.PipelineFull(ctx, pipeline)
	if err != nil {
		return false, err
	}
	p.full[pipeline] = full
	return full, nil
}
