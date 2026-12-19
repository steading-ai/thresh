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

	It("reports a failed delete, and leaves its cursor where it was without failing the pass, so the next pass reads the page again", func(ctx SpecContext) {
		var reported []string
		ts.Error = func(_ context.Context, msg string, _ ...any) { reported = append(reported, msg) }
		add("bound", state.EnvBound)
		add("ended", state.EnvTerminated)
		pub.deleteErr = errors.New("AccessDeniedException: not authorized to perform ssm:DeleteParameters")
		next, n, err := ts.Sweep(ctx, "1", 100)
		Expect(err).NotTo(HaveOccurred(), "a pass that fails is delivered again, with no dead-letter queue")
		Expect(next).To(Equal("1"))
		Expect(n).To(BeZero())
		Expect(reported).To(ConsistOf(ContainSubstring("deleting acquisition tokens")))
	})

	It("deletes nothing, and doesn't fail the pass, when it can't read an environment", func(ctx SpecContext) {
		var reported []string
		ts.Error = func(_ context.Context, msg string, _ ...any) { reported = append(reported, msg) }
		add("ended", state.EnvTerminated)
		ts.Store = unreadable{s}
		next, n, err := ts.Sweep(ctx, "", 100)
		Expect(err).NotTo(HaveOccurred())
		Expect(next).To(BeEmpty())
		Expect(n).To(BeZero())
		Expect(pub.deletes).To(BeEmpty())
		Expect(reported).To(ConsistOf(ContainSubstring("reading the environments")))
	})

	It("deletes the token of an environment that registered, whose withdrawal was throttled, once it has ended", func(ctx SpecContext) {
		c := newCalls()
		p := &provision.Provisioner{Store: s, Credentials: throttledWithdraw{credentials{calls: c}}, Tokens: credentials{calls: c}}
		add("e1", state.EnvBound)
		Expect(p.Registered(ctx, "e1")).To(Succeed(), "a throttled withdrawal doesn't fail the record")

		next, _, err := ts.Sweep(ctx, "", 100)
		Expect(err).NotTo(HaveOccurred())
		Expect(next).To(BeEmpty())
		Expect(pub.deletes).To(BeEmpty(), "a live environment's token stays")

		s.envs["e1"] = provision.Env{ID: "e1", State: state.EnvTerminated, Version: state.First.Next(), Registered: true}
		Expect(p.Gone(ctx, s.envs["e1"])).To(Succeed())
		Expect(c.withdrawn).To(Equal(map[string]int{"e1": 1}), "Gone leaves the withdrawal to Registered")
		Expect(c.revoked).To(Equal(map[string]int{"e1": 1}))

		_, _, err = ts.Sweep(ctx, "", 100)
		Expect(err).NotTo(HaveOccurred())
		Expect(pub.deletes).To(Equal([][]string{{"e1"}}))
		Expect(pub.ids).To(BeEmpty())
	})
})

// unreadable is a store whose environments can't be read.
type unreadable struct{ *store }

func (unreadable) Env(context.Context, string) (provision.Env, error) {
	return provision.Env{}, errors.New("ProvisionedThroughputExceededException")
}
