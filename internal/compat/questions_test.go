package compat_test

import (
	"os"
	"path/filepath"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/compat"
	"github.com/steading-ai/thresh/internal/testsupport"
)

func questions() ([]compat.Question, []string) {
	GinkgoHelper()
	ids, err := compat.QuestionIDs(root + "/docs/specs/016-open-questions.md")
	Expect(err).NotTo(HaveOccurred())
	qs, err := compat.LoadQuestions(root + "/docs/compatibility/open-questions.md")
	Expect(err).NotTo(HaveOccurred())
	return qs, ids
}

// aliases is every node that owns a matrix entry, and the nodes that own
// only questions.
func aliases() []string {
	GinkgoHelper()
	m, _ := load()
	owners := []string{"t-recovery", "t-agent-image", "t-question-triage"}
	for _, e := range m.Operations {
		owners = append(owners, e.Owner)
	}
	return owners
}

func byID(qs []compat.Question) map[string]compat.Question {
	m := map[string]compat.Question{}
	for _, q := range qs {
		m[q.ID] = q
	}
	return m
}

var _ = Describe("The open-question triage", Label(testsupport.Unit, testsupport.Req(6)), func() {
	It("classes each of the index's 154 IDs once, in order, with a class and an owner", func() {
		qs, ids := questions()
		Expect(ids).To(HaveLen(154))
		Expect(compat.CheckQuestions(qs, ids, aliases(), root)).To(Succeed())
		closed := byID(qs)["Q-012-10"]
		Expect(closed.Class).To(Equal("not-applicable"))
		Expect(closed.Decision).To(Equal("closed upstream"))
	})

	It("keeps experiments the exception", func() {
		qs, _ := questions()
		n := 0
		for _, q := range qs {
			if q.Class == "experiment" {
				n++
			}
		}
		Expect(n).To(BeNumerically("<=", 15))
	})

	DescribeTable("classes each family as the work order expects",
		func(class, owner string, ids ...string) {
			qs, _ := questions()
			m := byID(qs)
			for _, id := range ids {
				Expect(m[id].Class).To(Equal(class), id)
				if owner != "" {
					Expect(m[id].Owner).To(Equal(owner), id)
				}
			}
		},
		Entry("streaming", "not-applicable", "", "Q-005-01", "Q-005-02", "Q-005-03", "Q-005-04", "Q-005-05", "Q-005-06", "Q-005-07", "Q-005-08", "Q-005-09", "Q-005-10", "Q-005-11", "Q-005-12", "Q-015-02", "Q-015-03", "Q-015-04", "Q-015-05"),
		Entry("endpoint rotation", "not-applicable", "", "Q-002-09", "Q-003-10", "Q-004-04"),
		Entry("acquire replay", "decided", "t-edge-job-run", "Q-006-04", "Q-014-09"),
		Entry("finish replay", "decided", "t-edge-job-run", "Q-007-04"),
		Entry("chunk replay", "decided", "t-logs-ingest", "Q-008-02", "Q-014-02"),
		Entry("artifact batch replay", "decided", "t-artifacts", "Q-009-04"),
		Entry("upload replay", "decided", "t-pipeline-upload", "Q-010-01"),
		Entry("annotation replay", "decided", "t-annotations", "Q-011-07"),
		Entry("step update replay", "decided", "t-steps-api", "Q-011-12"),
		Entry("recovery", "decided", "t-recovery", "Q-006-05", "Q-007-01", "Q-007-02", "Q-014-08"),
		Entry("token scope and lifetime", "decided", "docs/security.md", "Q-002-03", "Q-002-04", "Q-002-05", "Q-002-06", "Q-011-04", "Q-012-11"),
		Entry("exit 28", "safeguard", "", "Q-006-06"),
		Entry("priority", "decided", "docs/adr/0005-capacity-and-scheduling.md", "Q-006-11", "Q-015-07"),
	)

	It("gives the owner of t-edge-job-run its acquire, start, state and finish questions", func() {
		qs, _ := questions()
		var owned []string
		for _, q := range qs {
			if q.Owner == "t-edge-job-run" {
				owned = append(owned, q.ID)
			}
		}
		Expect(owned).To(ContainElements("Q-006-01", "Q-006-04", "Q-007-03", "Q-007-04", "Q-007-09", "Q-014-09"))
	})

	It("refuses a line that starts like a row and doesn't parse", func() {
		path := filepath.Join(GinkgoT().TempDir(), "t.md")
		Expect(os.WriteFile(path, []byte("| Q-001-01 | decided | t-a |\n"), 0o600)).To(Succeed())
		_, err := compat.LoadQuestions(path)
		Expect(err).To(MatchError(ContainSubstring("a row that isn't id | class | owner | decision")))
	})

	It("refuses a missing, repeated or misordered ID, a bad class or owner, and a safeguard without its terms", func() {
		ids := []string{"Q-001-01", "Q-001-02", "Q-001-03"}
		known := []string{"t-edge-skeleton", "t-a"}
		ok := func(id string) compat.Question {
			return compat.Question{ID: id, Class: "decided", Owner: "t-edge-skeleton", Decision: "d"}
		}
		Expect(compat.CheckQuestions([]compat.Question{ok("Q-001-01"), ok("Q-001-02"), ok("Q-001-03")}, ids, known, root)).To(Succeed())
		Expect(compat.CheckQuestions([]compat.Question{ok("Q-001-02"), ok("Q-001-01"), ok("Q-001-03")}, ids, known, root)).
			To(MatchError("the triage isn't in the index's order"))
		Expect(compat.CheckQuestions([]compat.Question{ok("Q-001-01"), ok("Q-001-02")}, ids, known, root)).
			To(MatchError("Q-001-03: in the index but not the triage"))

		bad := []compat.Question{
			ok("Q-001-01"), ok("Q-001-01"),
			{ID: "Q-001-02", Class: "maybe", Owner: "docs/nowhere.md", Decision: "d"},
			{ID: "Q-009-99", Class: "decided", Owner: "t-x", Decision: "d"},
			{ID: "Q-001-03", Class: "decided", Owner: "t-edge-skeletn", Decision: "d"},
		}
		err := compat.CheckQuestions(bad, ids, known, root)
		Expect(err).To(MatchError(ContainSubstring("Q-001-01: listed twice")))
		Expect(err).To(MatchError(ContainSubstring(`Q-001-02: class "maybe"`)))
		Expect(err).To(MatchError(ContainSubstring(`Q-001-02: owner "docs/nowhere.md" is neither`)))
		Expect(err).To(MatchError(ContainSubstring("Q-009-99: not in the index")))
		Expect(err).To(MatchError(ContainSubstring(`Q-001-03: owner "t-edge-skeletn" isn't a known node alias`)))

		err = compat.CheckQuestions([]compat.Question{
			{ID: "Q-001-01", Class: "safeguard", Owner: "t-a", Decision: "Thresh copes."},
			{ID: "Q-001-02", Class: "experiment", Owner: "docs/security.md", Decision: "run it"},
			{ID: "Q-001-03", Class: "decided", Owner: "", Decision: ""},
		}, ids, known, root)
		Expect(err).To(MatchError(ContainSubstring("Q-001-01: is a safeguard")))
		Expect(err).To(MatchError(ContainSubstring("Q-001-02: is an experiment")))
		Expect(err).To(MatchError(ContainSubstring("Q-001-03: has no owner")))
		Expect(err).To(MatchError(ContainSubstring("Q-001-03: gives no decision")))
	})
})
