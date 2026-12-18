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

// fakeStore holds a cluster's queues and its waiting jobs, and records
// placements.
type fakeStore struct {
	listed   []config.Queue
	unplaced []targeting.Unplaced
	waiting  map[string]targeting.Unplaced
	// versions are jobs' current versions, where a placement read an
	// older one.
	versions map[string]state.Version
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

func (f *fakeStore) Waiting(_ context.Context, id string) (targeting.Unplaced, bool, error) {
	u, ok := f.waiting[id]
	return u, ok, nil
}

func (f *fakeStore) Place(_ context.Context, _ string, u targeting.Unplaced, queueID string) error {
	if f.fail != nil {
		return f.fail
	}
	if f.stale[u.JobID] || (f.versions[u.JobID] != 0 && f.versions[u.JobID] != u.Version) {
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

	It("places what a new queue matches, and leaves the rest", func(ctx SpecContext) {
		f.listed = []config.Queue{defaultQ, gpu}
		f.unplaced = []targeting.Unplaced{
			{JobID: "gpu-job", Rules: targeting.Rules{"queue": "gpu"}, Version: state.First},
			{JobID: "mac-job", Rules: targeting.Rules{"queue": "mac"}, Version: state.First},
		}
		Expect((&targeting.Service{Store: f}).QueueChanged(ctx, gpu)).To(Succeed())
		Expect(f.placed).To(Equal(map[string]string{"gpu-job": gpu.ID}))
	})

	It("reads a job that moved meanwhile again, placing it while it still waits and leaving it once it doesn't", func(ctx SpecContext) {
		f.listed = []config.Queue{defaultQ}
		f.unplaced = []targeting.Unplaced{
			{JobID: "made-waiting", Rules: targeting.Rules{}, Version: state.First},
			{JobID: "canceled", Rules: targeting.Rules{}, Version: state.First},
			{JobID: "kept", Rules: targeting.Rules{}, Version: state.First},
		}
		f.versions = map[string]state.Version{"made-waiting": state.First.Next(), "canceled": state.First.Next()}
		f.waiting = map[string]targeting.Unplaced{"made-waiting": {JobID: "made-waiting", Rules: targeting.Rules{}, Version: state.First.Next()}}
		Expect((&targeting.Service{Store: f}).QueueChanged(ctx, defaultQ)).To(Succeed())
		Expect(f.placed).To(Equal(map[string]string{"made-waiting": defaultQ.ID, "kept": defaultQ.ID}))
	})

	It("fails with the job stale, for the record to be redelivered, when it keeps moving, having placed the rest", func(ctx SpecContext) {
		f.listed = []config.Queue{defaultQ}
		f.waiting = map[string]targeting.Unplaced{"busy": {JobID: "busy", Rules: targeting.Rules{}}}
		f.stale["busy"] = true
		s := &targeting.Service{Store: f}
		Expect(s.JobCreated(ctx, "main", "busy")).To(MatchError(targeting.ErrStale))
		f.unplaced = []targeting.Unplaced{{JobID: "busy", Rules: targeting.Rules{}}, {JobID: "kept", Rules: targeting.Rules{}}}
		Expect(s.QueueChanged(ctx, defaultQ)).To(MatchError(targeting.ErrStale))
		Expect(f.placed).To(Equal(map[string]string{"kept": defaultQ.ID}))
	})

	It("places a job created unplaced that a queue written meanwhile matches, and only a job still waiting", func(ctx SpecContext) {
		f.listed = []config.Queue{defaultQ, gpu}
		f.waiting = map[string]targeting.Unplaced{
			"gpu-job": {JobID: "gpu-job", Rules: targeting.Rules{"queue": "gpu"}, Version: state.First},
			"mac-job": {JobID: "mac-job", Rules: targeting.Rules{"queue": "mac"}, Version: state.First},
		}
		s := &targeting.Service{Store: f}
		for _, id := range []string{"gpu-job", "mac-job", "placed-already"} {
			Expect(s.JobCreated(ctx, "main", id)).To(Succeed(), id)
		}
		Expect(f.placed).To(Equal(map[string]string{"gpu-job": gpu.ID}))
		delete(f.waiting, "gpu-job")
		Expect(s.JobCreated(ctx, "main", "gpu-job")).To(Succeed(), "a redelivered record finds the job placed")
	})

	It("places a new job, or records why it can't, without refusing it", func() {
		Expect(targeting.Place(main, map[string]string{"queue": "gpu"}, map[string]string{"os": "linux"})).
			To(Equal(targeting.Placement{QueueID: gpu.ID, Rules: targeting.Rules{"queue": "gpu", "os": "linux"}}))
		p := targeting.Place(main, map[string]string{"os": "windows"}, nil)
		Expect(p.QueueID).To(BeEmpty())
		Expect(p.Reason).To(Equal("no queue matches the agents rules {os=windows}"))
	})

	It("places a job's recorded rules again against the queues as they are now, as a retry is", func() {
		rules := targeting.Rules{"queue": "gpu", "os": "linux"}
		Expect(targeting.PlaceRules(main, rules)).To(Equal(targeting.Placement{QueueID: gpu.ID, Rules: rules}))
		gone := targeting.Cluster{ID: main.ID, Queues: []config.Queue{defaultQ}}
		p := targeting.PlaceRules(gone, rules)
		Expect(p.QueueID).To(BeEmpty())
		Expect(p.Rules).To(Equal(rules))
		Expect(p.Reason).To(ContainSubstring(`has no queue "gpu"`))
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

	It("resolves with the queue as the cluster holds it now when the record is older", func(ctx SpecContext) {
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
