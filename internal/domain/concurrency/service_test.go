package concurrency_test

import (
	"context"
	"errors"
	"slices"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/concurrency"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// fakeStore is one group held in memory, with the limit check Acquire's
// condition makes.
type fakeStore struct {
	holders []string
	members map[string]concurrency.Member
	// steal makes the next Acquire of a job lose to another writer that
	// took the slot for a job of its own.
	steal map[string]string
	reads int
	// names are the groups Groups lists, and offered those Group read.
	names   []string
	offered []string
}

func (f *fakeStore) Group(_ context.Context, name string) (concurrency.Group, error) {
	f.reads++
	f.offered = append(f.offered, name)
	g := concurrency.Group{Name: name, Holders: slices.Clone(f.holders)}
	for _, m := range f.members {
		g.Members = append(g.Members, m)
	}
	return g, nil
}

func (f *fakeStore) Groups(_ context.Context, after string, _ int) ([]string, string, error) {
	if after != "" {
		return nil, "", nil
	}
	return f.names, "", nil
}

func (f *fakeStore) Acquire(_ context.Context, _ string, m concurrency.Member) error {
	if thief, ok := f.steal[m.JobID]; ok {
		delete(f.steal, m.JobID)
		f.holders = append(f.holders, thief)
		delete(f.members, thief)
		return concurrency.ErrLost
	}
	cur, ok := f.members[m.JobID]
	if !ok || cur.Version != m.Version || len(f.holders) >= m.Limit {
		return concurrency.ErrLost
	}
	f.holders = append(f.holders, m.JobID)
	delete(f.members, m.JobID)
	return nil
}

func (f *fakeStore) Wait(_ context.Context, m concurrency.Member) error {
	cur, ok := f.members[m.JobID]
	if !ok || cur.Version != m.Version || cur.State != state.JobLimiting {
		return concurrency.ErrLost
	}
	cur.State, cur.Version = state.JobLimited, cur.Version.Next()
	f.members[m.JobID] = cur
	return nil
}

func (f *fakeStore) Release(_ context.Context, _, id string) error {
	f.holders = slices.DeleteFunc(f.holders, func(h string) bool { return h == id })
	delete(f.members, id)
	return nil
}

var errBroken = errors.New("broken")

type brokenStore struct{ fakeStore }

func (b *brokenStore) Acquire(context.Context, string, concurrency.Member) error { return errBroken }

// losingStore loses every Acquire, as a group contended without end.
type losingStore struct{ fakeStore }

func (l *losingStore) Acquire(context.Context, string, concurrency.Member) error {
	return concurrency.ErrLost
}

var _ = Describe("offering a group's slots", Label(testsupport.Unit, testsupport.Req(15)), func() {
	var (
		f *fakeStore
		s *concurrency.Service
	)
	BeforeEach(func() {
		f = &fakeStore{members: map[string]concurrency.Member{}, steal: map[string]string{}}
		s = &concurrency.Service{Store: f}
	})
	add := func(m concurrency.Member) { f.members[m.JobID] = m }

	It("admits the oldest limiting job and moves the rest to limited", func(ctx SpecContext) {
		add(member("a", "1", state.JobLimiting, 1))
		add(member("b", "2", state.JobLimiting, 1))
		Expect(s.Offer(ctx, "deploy")).To(Succeed())
		Expect(f.holders).To(Equal([]string{"a"}))
		Expect(f.members["b"].State).To(Equal(state.JobLimited))
	})

	It("leaves a pending member queued rather than moving it", func(ctx SpecContext) {
		add(member("a", "1", state.JobPending, 1))
		add(member("b", "2", state.JobLimiting, 1))
		Expect(s.Offer(ctx, "deploy")).To(Succeed())
		Expect(f.holders).To(BeEmpty())
		Expect(f.members["a"].State).To(Equal(state.JobPending))
		Expect(f.members["b"].State).To(Equal(state.JobLimited))
	})

	It("reads the group again after losing a slot to another writer, and moves its job to limited", func(ctx SpecContext) {
		add(member("a", "1", state.JobLimiting, 1))
		add(member("b", "2", state.JobLimiting, 1))
		f.steal["a"] = "b"
		Expect(s.Offer(ctx, "deploy")).To(Succeed())
		Expect(f.reads).To(Equal(2))
		Expect(f.holders).To(Equal([]string{"b"}))
		Expect(f.members["a"].State).To(Equal(state.JobLimited))
	})

	It("offers a released slot to the next job, as one ending does", func(ctx SpecContext) {
		f.holders = []string{"a"}
		add(member("b", "2", state.JobLimited, 1))
		Expect(s.Ended(ctx, "deploy", "a")).To(Succeed())
		Expect(f.holders).To(Equal([]string{"b"}))
	})

	It("gives a slot to a job created at a higher limit while the one ahead at a lower limit waits", func(ctx SpecContext) {
		f.holders = []string{"h1", "h2"}
		add(member("old", "1", state.JobLimited, 2))
		add(member("new", "2", state.JobLimiting, 4))
		Expect(s.Offer(ctx, "deploy")).To(Succeed())
		Expect(f.holders).To(ConsistOf("h1", "h2", "new"))
		Expect(f.members["old"].State).To(Equal(state.JobLimited))
	})

	It("returns ErrLost once it has lost its attempts, so its trigger is retried", func(ctx SpecContext) {
		l := &losingStore{fakeStore{members: map[string]concurrency.Member{}}}
		l.members["a"] = member("a", "1", state.JobLimiting, 1)
		Expect((&concurrency.Service{Store: l}).Offer(ctx, "deploy")).To(MatchError(concurrency.ErrLost))
		Expect(l.reads).To(Equal(3))
	})

	It("sweeps every group the store lists, offering each one's slots", func(ctx SpecContext) {
		f.names = []string{"build", "deploy"}
		next, n, err := (&concurrency.Sweep{Service: s}).Sweep(ctx, "", 10)
		Expect(err).NotTo(HaveOccurred())
		Expect(next).To(BeEmpty())
		Expect(n).To(Equal(2))
		Expect(f.offered).To(Equal([]string{"build", "deploy"}))
	})

	It("returns a store's error, naming the group and job", func(ctx SpecContext) {
		b := &brokenStore{fakeStore{members: map[string]concurrency.Member{}}}
		b.members["a"] = member("a", "1", state.JobLimiting, 1)
		err := (&concurrency.Service{Store: b}).Offer(ctx, "deploy")
		Expect(err).To(MatchError(errBroken))
		Expect(err.Error()).To(ContainSubstring(`"deploy"`))
		Expect(err.Error()).To(ContainSubstring("job a"))
	})
})
