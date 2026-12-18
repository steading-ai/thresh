package items_test

import (
	"regexp"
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
	alias := regexp.MustCompile(`#\d+`)
	clause := regexp.MustCompile(`(SET|REMOVE) ((?:[^\n]|\n[^SR])*)`)

	// clauses returns how the update writes each attribute other than
	// version: "set", "set if absent" or "remove".
	clauses := func(from, to state.BuildState) map[string]string {
		u := items.RecordTimes(expression.Set(expression.Name("version"), expression.Value(2)), from, to, now)
		e, err := expression.NewBuilder().WithUpdate(u).Build()
		Expect(err).NotTo(HaveOccurred())
		out := map[string]string{}
		for _, m := range clause.FindAllStringSubmatch(*e.Update(), -1) {
			for c := range strings.SplitSeq(m[2], ", ") {
				switch name := e.Names()[alias.FindString(c)]; {
				case name == "version" || name == "":
				case m[1] == "REMOVE":
					out[name] = "remove"
				case strings.Contains(c, "if_not_exists"):
					out[name] = "set if absent"
				default:
					out[name] = "set"
				}
			}
		}
		return out
	}

	DescribeTable("by the move a write makes", func(from, to state.BuildState, want map[string]string) {
		Expect(clauses(from, to)).To(Equal(want))
	},
		Entry("a job starting records started_at", state.BuildScheduled, state.BuildRunning, map[string]string{"started_at": "set if absent"}),
		Entry("a started job failing first records started_at", state.BuildScheduled, state.BuildFailing, map[string]string{"started_at": "set if absent"}),
		Entry("a block step first records nothing", state.BuildScheduled, state.BuildBlocked, map[string]string{}),
		Entry("an unblocked build running records started_at", state.BuildBlocked, state.BuildRunning, map[string]string{"started_at": "set if absent"}),
		Entry("a cancel before any job started records nothing", state.BuildScheduled, state.BuildCanceling, map[string]string{}),
		Entry("its end records both, started_at only if absent", state.BuildCanceling, state.BuildCanceled, map[string]string{"started_at": "set if absent", "finished_at": "set"}),
		Entry("going straight from scheduled to an outcome records both", state.BuildScheduled, state.BuildSkipped, map[string]string{"started_at": "set if absent", "finished_at": "set"}),
		Entry("passing records finished_at", state.BuildRunning, state.BuildPassed, map[string]string{"started_at": "set if absent", "finished_at": "set"}),
		Entry("a retry reopening a passed build removes finished_at", state.BuildPassed, state.BuildRunning, map[string]string{"started_at": "set if absent", "finished_at": "remove"}),
		Entry("a retry reopening a failed build removes finished_at", state.BuildFailed, state.BuildRunning, map[string]string{"started_at": "set if absent", "finished_at": "remove"}),
		Entry("failing while running keeps started_at", state.BuildRunning, state.BuildFailing, map[string]string{"started_at": "set if absent"}),
		Entry("staying in a state records nothing", state.BuildRunning, state.BuildRunning, map[string]string{}),
	)
})
