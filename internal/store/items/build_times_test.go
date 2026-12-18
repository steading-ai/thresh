package items_test

import (
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("a build's started_at and finished_at", Label(testsupport.Unit, testsupport.Req(17), testsupport.Op("job.start")), func() {
	now := time.Date(2026, 12, 18, 9, 17, 0, 0, time.UTC)

	// clauses returns the attributes the update sets and those it
	// removes.
	clauses := func(from, to state.BuildState) (set, removed []string) {
		u := items.RecordTimes(expression.Set(expression.Name("version"), expression.Value(2)), from, to, now)
		e, err := expression.NewBuilder().WithUpdate(u).Build()
		Expect(err).NotTo(HaveOccurred())
		for alias, name := range e.Names() {
			if name == "version" {
				continue
			}
			if _, remove, ok := strings.Cut(*e.Update(), "REMOVE "); ok && strings.Contains(remove, alias) {
				removed = append(removed, name)
			} else {
				set = append(set, name)
			}
		}
		return set, removed
	}

	DescribeTable("by the move a write makes", func(from, to state.BuildState, set, removed []string) {
		s, r := clauses(from, to)
		Expect(s).To(ConsistOf(set))
		Expect(r).To(ConsistOf(removed))
	},
		Entry("starting records started_at", state.BuildScheduled, state.BuildRunning, []string{"started_at"}, nil),
		Entry("passing records finished_at", state.BuildRunning, state.BuildPassed, []string{"finished_at"}, nil),
		Entry("going straight from scheduled to an outcome records both", state.BuildScheduled, state.BuildCanceled, []string{"started_at", "finished_at"}, nil),
		Entry("a retry reopening a failed build removes finished_at", state.BuildFailed, state.BuildFailing, nil, []string{"finished_at"}),
		Entry("staying in a state records nothing", state.BuildRunning, state.BuildRunning, nil, nil),
		Entry("failing while running records nothing", state.BuildRunning, state.BuildFailing, nil, nil),
	)
})
