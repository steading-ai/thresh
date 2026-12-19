package provision_test

import (
	"context"
	"errors"
	"slices"
	"strconv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/provision"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/timers"
)

// published keeps tokens by environment, in order, and pages through them
// with the index of the next as the cursor, as Moto does. It records each
// delete; stale keeps listing the tokens it deleted.
type published struct {
	ids       []string
	deletes   [][]string
	deleteErr error
	stale     bool
}

func (p *published) Page(_ context.Context, cursor string, limit int) ([]string, string, error) {
	start := 0
	if cursor != "" {
		start, _ = strconv.Atoi(cursor)
	}
	end := min(start+limit, len(p.ids))
	next := ""
	if end < len(p.ids) {
		next = strconv.Itoa(end)
	}
	return slices.Clone(p.ids[start:end]), next, nil
}

func (p *published) Delete(_ context.Context, ids []string) error {
	if p.deleteErr != nil {
		return p.deleteErr
	}
	p.deletes = append(p.deletes, ids)
	if !p.stale {
		p.ids = slices.DeleteFunc(p.ids, func(id string) bool { return slices.Contains(ids, id) })
	}
	return nil
}

var _ = Describe("the acquisition-token sweep", Label(testsupport.Unit, testsupport.Req(27), testsupport.Req(23)), func() {
	var (
		s   *store
		pub *published
		ts  provision.TokenSweep
	)
	BeforeEach(func() {
		s = newStore(10)
		pub = &published{}
		ts = provision.TokenSweep{Store: s, Published: pub}
	})

	add := func(id string, st state.EnvState) {
		s.envs[id] = provision.Env{ID: id, State: st, Version: state.First}
		pub.ids = append(pub.ids, id)
	}

	It("is a reconciler step", func() {
		var _ timers.Step = ts
		Expect(ts.Name()).To(Equal("acquisition-tokens"))
	})

	It("deletes the tokens of ended environments, and keeps those of live ones and of environments its table doesn't hold", func(ctx SpecContext) {
		add("ended", state.EnvTerminated)
		add("failed", state.EnvFailed)
		add("booting", state.EnvBooting)
		add("bound", state.EnvBound)
		pub.ids = append(pub.ids, "another-deployments")

		next, n, err := ts.Sweep(ctx, "", 100)
		Expect(err).NotTo(HaveOccurred())
		Expect(next).To(BeEmpty())
		Expect(n).To(BeNumerically(">=", 5))
		Expect(pub.deletes).To(Equal([][]string{{"ended", "failed"}}))
		Expect(pub.ids).To(Equal([]string{"booting", "bound", "another-deployments"}))
	})

	It("deletes a batch a call, and skips none of the tokens its deletes move up a page whose cursor counts positions", func(ctx SpecContext) {
		for i := range 25 {
			add("e"+strconv.Itoa(i), state.EnvTerminated)
		}
		add("live", state.EnvBound)
		next, _, err := ts.Sweep(ctx, "", 100)
		Expect(err).NotTo(HaveOccurred())
		Expect(next).To(BeEmpty())
		Expect(pub.ids).To(Equal([]string{"live"}))
		Expect(pub.deletes).To(HaveLen(3))
		for _, d := range pub.deletes {
			Expect(len(d)).To(BeNumerically("<=", provision.WithdrawBatch))
		}
	})

	It("reads no more tokens than its limit, and resumes from where it deleted", func(ctx SpecContext) {
		add("live", state.EnvBound)
		for i := range 5 {
			add("e"+strconv.Itoa(i), state.EnvTerminated)
		}
		next, n, err := ts.Sweep(ctx, "1", 2)
		Expect(err).NotTo(HaveOccurred())
		Expect(n).To(Equal(2))
		Expect(next).To(Equal("1"), "the page it deleted from holds tokens it hasn't read")
		Expect(pub.deletes).To(Equal([][]string{{"e0", "e1"}}))
	})

	It("moves past a page its store still lists after deleting, rather than deleting it again", func(ctx SpecContext) {
		pub.stale = true
		add("ended", state.EnvTerminated)
		add("live", state.EnvBound)
		next, _, err := ts.Sweep(ctx, "", 100)
		Expect(err).NotTo(HaveOccurred())
		Expect(next).To(BeEmpty())
		Expect(pub.deletes).To(Equal([][]string{{"ended"}}))
	})

	It("leaves its cursor where it was when the delete fails, so the next pass reads the page again", func(ctx SpecContext) {
		add("bound", state.EnvBound)
		add("ended", state.EnvTerminated)
		pub.deleteErr = errors.New("throttled until the pass ran out of time")
		next, n, err := ts.Sweep(ctx, "1", 100)
		Expect(err).To(MatchError(pub.deleteErr))
		Expect(next).To(Equal("1"))
		Expect(n).To(BeZero())
	})
})
