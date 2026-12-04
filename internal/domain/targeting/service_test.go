package targeting_test

import (
	"context"
	"errors"
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/domain/targeting"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// fakeStore lists a cluster's queues as a lagging index might, and
// records placements.
type fakeStore struct {
	listed   []config.Queue
	unplaced []targeting.Unplaced
	stale    map[string]bool
	placed   map[string]string
	fail     error
}

func (f *fakeStore) Cluster(_ context.Context, id string) (targeting.Cluster, error) {
	return targeting.Cluster{ID: id, Queues: f.listed}, nil
}

func (f *fakeStore) Unplaced(context.Context, string) ([]targeting.Unplaced, error) {
	return f.unplaced, nil
}

func (f *fakeStore) Place(_ context.Context, _ string, u targeting.Unplaced, queueID string) error {
	if f.fail != nil {
		return f.fail
	}
	if f.stale[u.JobID] {
		return fmt.Errorf("job %s: %w", u.JobID, targeting.ErrStale)
	}
	f.placed[u.JobID] = queueID
	return nil
}

var _ = Describe("placing waiting jobs when a queue changes", Label(testsupport.Unit, testsupport.Req(14)), func() {
	var f *fakeStore

	BeforeEach(func() {
		testsupport.ForbidNetwork()
		f = &fakeStore{stale: map[string]bool{}, placed: map[string]string{}}
	})

	It("places what a new queue matches, though the index doesn't list it yet, and leaves the rest", func(ctx SpecContext) {
		f.listed = []config.Queue{defaultQ}
		f.unplaced = []targeting.Unplaced{
			{JobID: "gpu-job", Rules: targeting.Rules{"queue": "gpu"}, Version: state.First},
			{JobID: "mac-job", Rules: targeting.Rules{"queue": "mac"}, Version: state.First},
		}
		Expect((&targeting.Service{Store: f}).QueueChanged(ctx, gpu)).To(Succeed())
		Expect(f.placed).To(Equal(map[string]string{"gpu-job": gpu.ID}))
	})

	It("resolves with the queue as its write left it, not as the index lists it", func(ctx SpecContext) {
		f.listed = []config.Queue{defaultQ}
		changed := defaultQ
		changed.Template.Tags = map[string]string{"os": "windows"}
		f.unplaced = []targeting.Unplaced{{JobID: "win", Rules: targeting.Rules{"os": "windows"}}}
		Expect((&targeting.Service{Store: f}).QueueChanged(ctx, changed)).To(Succeed())
		Expect(f.placed).To(Equal(map[string]string{"win": defaultQ.ID}))
	})

	It("takes a queue just made default as the default, though the index still lists the old one", func(ctx SpecContext) {
		f.listed = []config.Queue{defaultQ, gpu}
		changed := gpu
		changed.Default = true
		f.unplaced = []targeting.Unplaced{{JobID: "j", Rules: targeting.Rules{"gpu": "a10"}}}
		Expect((&targeting.Service{Store: f}).QueueChanged(ctx, changed)).To(Succeed())
		Expect(f.placed).To(Equal(map[string]string{"j": gpu.ID}))
	})

	It("leaves a job that moved meanwhile to the write that moved it, and places the rest", func(ctx SpecContext) {
		f.listed = []config.Queue{defaultQ}
		f.unplaced = []targeting.Unplaced{{JobID: "moved", Rules: targeting.Rules{}}, {JobID: "kept", Rules: targeting.Rules{}}}
		f.stale["moved"] = true
		Expect((&targeting.Service{Store: f}).QueueChanged(ctx, defaultQ)).To(Succeed())
		Expect(f.placed).To(Equal(map[string]string{"kept": defaultQ.ID}))
	})

	It("places a new job, or records why it can't, without refusing it", func() {
		Expect(targeting.Place(main, map[string]string{"queue": "gpu"}, map[string]string{"os": "linux"})).
			To(Equal(targeting.Placement{QueueID: gpu.ID, Rules: targeting.Rules{"queue": "gpu", "os": "linux"}}))
		p := targeting.Place(main, map[string]string{"os": "windows"}, nil)
		Expect(p.QueueID).To(BeEmpty())
		Expect(p.Reason).To(Equal("no queue matches the agents rules {os=windows}"))
	})
})

var _ = Describe("placing waiting jobs, when the store fails or the record is old", Label(testsupport.Unit, testsupport.Req(14)), func() {
	var f *fakeStore

	BeforeEach(func() {
		testsupport.ForbidNetwork()
		f = &fakeStore{stale: map[string]bool{}, placed: map[string]string{}}
	})

	It("returns a failure other than a moved job, for the record to be redelivered", func(ctx SpecContext) {
		f.listed = []config.Queue{defaultQ}
		f.unplaced = []targeting.Unplaced{{JobID: "j", Rules: targeting.Rules{}}}
		f.fail = errors.New("transaction conflict")
		Expect((&targeting.Service{Store: f}).QueueChanged(ctx, defaultQ)).To(MatchError(f.fail))
	})

	It("resolves with the listed queue when the record is older than it", func(ctx SpecContext) {
		listed := defaultQ
		listed.Version = 3
		f.listed = []config.Queue{listed}
		old := defaultQ
		old.Version = 2
		old.Template.Tags = map[string]string{"os": "windows"}
		f.unplaced = []targeting.Unplaced{{JobID: "win", Rules: targeting.Rules{"os": "windows"}}}
		Expect((&targeting.Service{Store: f}).QueueChanged(ctx, old)).To(Succeed())
		Expect(f.placed).To(BeEmpty())
	})

	It("places a job again without harm when the record is redelivered", func(ctx SpecContext) {
		f.listed = []config.Queue{defaultQ}
		f.unplaced = []targeting.Unplaced{{JobID: "j", Rules: targeting.Rules{}}}
		s := &targeting.Service{Store: f}
		Expect(s.QueueChanged(ctx, defaultQ)).To(Succeed())
		f.unplaced = nil
		Expect(s.QueueChanged(ctx, defaultQ)).To(Succeed())
		Expect(f.placed).To(Equal(map[string]string{"j": defaultQ.ID}))
	})
})
