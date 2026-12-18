package schedule_test

import (
	"context"
	"errors"
	"sort"
	"sync"
	"time"

	"github.com/steading-ai/workshop/idempotency"

	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/schedule"
)

// store keeps schedules in memory, committing each write's receipt.
type store struct {
	mu        sync.Mutex
	schedules map[string]schedule.Schedule
	receipts  *receipts
	fail      error
	// failDelete, when set, refuses every delete with it.
	failDelete error
}

func newStore(r *receipts) *store {
	return &store{schedules: map[string]schedule.Schedule{}, receipts: r}
}

func (s *store) Schedules(_ context.Context, pipelineID string) ([]schedule.Schedule, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []schedule.Schedule
	for _, sc := range s.schedules {
		if sc.PipelineID == pipelineID {
			out = append(out, sc)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

func (s *store) Schedule(_ context.Context, pipelineID, id string) (schedule.Schedule, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sc, ok := s.schedules[id]
	if !ok || sc.PipelineID != pipelineID {
		return schedule.Schedule{}, schedule.ErrNotFound
	}
	return sc, nil
}

func (s *store) Put(_ context.Context, sc schedule.Schedule, prev int64, w idempotency.Write) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fail != nil {
		return s.fail
	}
	have, ok := s.schedules[sc.ID]
	switch {
	case prev == 0 && ok, prev != 0 && ok && have.Epoch != prev:
		return schedule.ErrStale
	case prev != 0 && !ok:
		return schedule.ErrNotFound
	}
	s.schedules[sc.ID] = sc
	return s.receipts.commit(w)
}

func (s *store) Delete(_ context.Context, pipelineID, id string, w idempotency.Write) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failDelete != nil {
		return s.failDelete
	}
	if sc, ok := s.schedules[id]; !ok || sc.PipelineID != pipelineID {
		return schedule.ErrNotFound
	}
	delete(s.schedules, id)
	return s.receipts.commit(w)
}

// timers records the Scheduler schedules the service keeps, and the
// calls made to it.
type timers struct {
	mu     sync.Mutex
	put    map[string]string
	epochs map[string]int64
	calls  []string
	fail   error
	// failPut, when set, refuses every put.
	failPut bool
}

func (t *timers) Put(_ context.Context, sc schedule.Schedule, c schedule.Cron) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.fail != nil {
		return t.fail
	}
	if t.failPut {
		return errors.New("scheduler unavailable")
	}
	expr, err := c.Expression()
	if err != nil {
		return err
	}
	t.put[sc.ID] = expr
	t.epochs[sc.ID] = sc.Epoch
	t.calls = append(t.calls, "put "+sc.ID)
	return nil
}

func (t *timers) Delete(_ context.Context, id string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.fail != nil {
		return t.fail
	}
	delete(t.put, id)
	delete(t.epochs, id)
	t.calls = append(t.calls, "delete "+id)
	return nil
}

type receiptWrite struct {
	key     idempotency.Key
	receipt idempotency.Receipt
}

type receipts struct {
	mu   sync.Mutex
	held map[idempotency.Key]idempotency.Receipt
}

func newReceipts() *receipts { return &receipts{held: map[idempotency.Key]idempotency.Receipt{}} }

func (r *receipts) Lookup(_ context.Context, k idempotency.Key) (idempotency.Receipt, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	got, ok := r.held[k]
	return got, ok, nil
}

func (r *receipts) ReceiptWrite(k idempotency.Key, hash [32]byte, response []byte, expiresAt time.Time) (idempotency.Write, error) {
	return receiptWrite{k, idempotency.Receipt{Hash: hash, Response: response, ExpiresAt: expiresAt}}, nil
}

var errReceiptTaken = errors.New("the receipt exists")

func (r *receipts) commit(w idempotency.Write) error {
	if w == nil {
		return nil
	}
	rw := w.(receiptWrite)
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.held[rw.key]; ok {
		return errReceiptTaken
	}
	r.held[rw.key] = rw.receipt
	return nil
}

// submitter records submissions, committing each one's receipt with it as
// the build's transaction does.
type submitter struct {
	mu          sync.Mutex
	receipts    *receipts
	submissions []build.Submission
	refuse      error
}

func (s *submitter) Submit(_ context.Context, sub build.Submission) (build.Submitted, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.refuse != nil {
		return build.Submitted{}, s.refuse
	}
	n := uint64(len(s.submissions) + 1)
	w, err := sub.Receipt(build.Created{Build: build.NewBuild{ID: "b"}, Number: n})
	if err != nil {
		return build.Submitted{}, err
	}
	if err := s.receipts.commit(w); err != nil {
		return build.Submitted{}, err
	}
	s.submissions = append(s.submissions, sub)
	return build.Submitted{BuildID: "b", Number: n}, nil
}

type pipelines map[string]config.Pipeline

func (p pipelines) Pipeline(_ context.Context, id string) (config.Pipeline, error) {
	if got, ok := p[id]; ok {
		return got, nil
	}
	return config.Pipeline{}, config.ErrNotFound
}
