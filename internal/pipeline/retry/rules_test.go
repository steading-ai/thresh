package retry_test

import (
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/pipeline"
	"github.com/steading-ai/thresh/internal/pipeline/retry"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// rules parses a command step's retry attribute, given as YAML.
func rules(yaml string) []pipeline.AutomaticRetry {
	GinkgoHelper()
	p, err := pipeline.Parse(strings.NewReader("steps:\n  - command: x\n    retry:\n" + yaml))
	Expect(err).NotTo(HaveOccurred())
	Expect(pipeline.Validate(p, pipeline.Build{})).To(Succeed())
	return p.Steps[0].Retry.Automatic
}

var _ = Describe("The automatic retry rules", Label(testsupport.Unit, testsupport.Req(21)), func() {
	BeforeEach(testsupport.ForbidNetwork)

	exit := func(code string) retry.Outcome { return retry.Outcome{ExitStatus: code} }

	DescribeTable("decide as Buildkite's retry page describes",
		func(yaml string, o retry.Outcome, used []int, want retry.Decision) {
			Expect(retry.Decide(rules(yaml), o, used)).To(Equal(want))
		},
		// "Retry attributes": automatic: true is exit_status, signal and
		// signal_reason "*", limit 2.
		Entry("automatic: true retries a failure", "      automatic: true\n", exit("1"), nil, retry.Decision{Retry: true}),
		Entry("automatic: true retries at most twice", "      automatic: true\n", exit("1"), []int{2}, retry.Decision{Reason: retry.LimitSpent}),
		// "Automatic retry attributes", exit_status: "*" matches 1 to 255,
		// excluding 0.
		Entry("* doesn't match a pass", "      automatic: true\n", exit("0"), nil, retry.Decision{Rule: -1, Reason: retry.NoRule}),
		Entry("* doesn't match -1", "      automatic: true\n", exit("-1"), nil, retry.Decision{Rule: -1, Reason: retry.NoRule}),
		// "Automatic retry attributes", exit_status examples: 2, and
		// [1, 5, 42, 255].
		Entry("exit_status 2 matches 2", "      automatic:\n        - exit_status: 2\n", exit("2"), nil, retry.Decision{Retry: true}),
		Entry("exit_status 2 doesn't match 3", "      automatic:\n        - exit_status: 2\n", exit("3"), nil, retry.Decision{Rule: -1, Reason: retry.NoRule}),
		Entry("exit_status [1, 5, 42, 255] matches 42", "      automatic:\n        - exit_status: [1, 5, 42, 255]\n", exit("42"), nil, retry.Decision{Retry: true}),
		Entry("exit_status [1, 5, 42, 255] doesn't match 43", "      automatic:\n        - exit_status: [1, 5, 42, 255]\n", exit("43"), nil, retry.Decision{Rule: -1, Reason: retry.NoRule}),
		// "Automatic retry attributes", signal example SIGINT.
		Entry("SIGINT matches int", "      automatic:\n        - signal: SIGINT\n",
			retry.Outcome{ExitStatus: "130", Signal: "int"}, nil, retry.Decision{Retry: true}),
		// "Automatic retry attributes", signal_reason: none matches no
		// reason, and a listed reason only itself.
		Entry("signal_reason none matches no reason", "      automatic:\n        - signal_reason: none\n", exit("1"), nil, retry.Decision{Retry: true}),
		Entry("signal_reason none doesn't match agent_stop", "      automatic:\n        - signal_reason: none\n",
			retry.Outcome{ExitStatus: "1", SignalReason: "agent_stop"}, nil, retry.Decision{Rule: -1, Reason: retry.NoRule}),
		Entry("signal_reason [agent_stop, stack_error] matches stack_error", "      automatic:\n        - signal_reason: [agent_stop, stack_error]\n",
			retry.Outcome{ExitStatus: "1", SignalReason: "stack_error"}, nil, retry.Decision{Retry: true}),
		// "Conditions on retries": the first matching rule decides, each
		// with its own limit.
		Entry("exit 5 takes the first rule", "      automatic:\n        - exit_status: 5\n          limit: 2\n        - exit_status: \"*\"\n          limit: 4\n",
			exit("5"), nil, retry.Decision{Retry: true, Rule: 0}),
		Entry("exit 5 past its rule's limit isn't retried by the next", "      automatic:\n        - exit_status: 5\n          limit: 2\n        - exit_status: \"*\"\n          limit: 4\n",
			exit("5"), []int{2, 0}, retry.Decision{Rule: 0, Reason: retry.LimitSpent}),
		Entry("exit 3 takes the wildcard rule", "      automatic:\n        - exit_status: 5\n          limit: 2\n        - exit_status: \"*\"\n          limit: 4\n",
			exit("3"), []int{2, 3}, retry.Decision{Retry: true, Rule: 1}),
		// "-1 exit status": a lost agent.
		Entry("a lost job by an exit_status -1 rule", "      automatic:\n        - exit_status: -1\n          limit: 2\n        - exit_status: 255\n          limit: 2\n",
			exit("-1"), nil, retry.Decision{Retry: true, Rule: 0}),
		Entry("a forced shutdown by an exit_status 255 rule", "      automatic:\n        - exit_status: -1\n          limit: 2\n        - exit_status: 255\n          limit: 2\n",
			exit("255"), nil, retry.Decision{Retry: true, Rule: 1}),
		// The combined conditions example: all of a rule's conditions
		// match.
		Entry("an agent refusal by its combined rule", "      automatic:\n        - exit_status: -1\n          signal_reason: agent_refused\n          limit: 3\n        - exit_status: \"*\"\n          limit: 2\n",
			retry.Outcome{ExitStatus: "-1", SignalReason: "agent_refused"}, []int{2, 0}, retry.Decision{Retry: true, Rule: 0}),
		Entry("-1 for another reason by neither rule", "      automatic:\n        - exit_status: -1\n          signal_reason: agent_refused\n          limit: 3\n        - exit_status: \"*\"\n          limit: 2\n",
			retry.Outcome{ExitStatus: "-1", SignalReason: "agent_stop"}, nil, retry.Decision{Rule: -1, Reason: retry.NoRule}),
		// "signal": case-insensitive, SIG optional, none for no signal.
		Entry("kill matches SIGKILL", "      automatic:\n        - signal: kill\n",
			retry.Outcome{ExitStatus: "137", Signal: "SIGKILL"}, nil, retry.Decision{Retry: true}),
		Entry("SIGKILL doesn't match SIGTERM", "      automatic:\n        - signal: SIGKILL\n",
			retry.Outcome{ExitStatus: "143", Signal: "SIGTERM"}, nil, retry.Decision{Rule: -1, Reason: retry.NoRule}),
		Entry("none matches no signal", "      automatic:\n        - signal: none\n",
			exit("1"), nil, retry.Decision{Retry: true}),
		Entry("none doesn't match a signal", "      automatic:\n        - signal: none\n",
			retry.Outcome{ExitStatus: "1", Signal: "SIGTERM"}, nil, retry.Decision{Rule: -1, Reason: retry.NoRule}),
		// "signal_reason": cancel matches a job that timed out.
		Entry("cancel matches a timed-out job", "      automatic:\n        - signal_reason: cancel\n",
			retry.Outcome{ExitStatus: "143", Signal: "SIGTERM", SignalReason: "cancel"}, nil, retry.Decision{Retry: true}),
		// "limit": 0 prevents a retry.
		Entry("limit 0 prevents a retry", "      automatic:\n        - signal_reason: stack_error\n          limit: 0\n        - exit_status: \"*\"\n",
			retry.Outcome{ExitStatus: "1", SignalReason: "stack_error"}, nil, retry.Decision{Rule: 0, Reason: retry.LimitSpent}),
	)

	It("refuses a limit over 10, and retries at most twice under a rule that sets none", func() {
		p, err := pipeline.Parse(strings.NewReader("steps:\n  - command: x\n    retry:\n      automatic:\n        - exit_status: 1\n          limit: 11\n"))
		Expect(err).NotTo(HaveOccurred())
		Expect(pipeline.Validate(p, pipeline.Build{})).To(MatchError(ContainSubstring("is 11, want 0 to 10")))

		r := rules("      automatic:\n        - exit_status: 1\n")
		used := []int{0}
		for retry.Decide(r, exit("1"), used).Retry {
			used[0]++
		}
		Expect(used[0]).To(Equal(2))
	})
})
