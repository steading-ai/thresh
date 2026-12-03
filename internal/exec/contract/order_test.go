package contract_test

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/exec"
	"github.com/steading-ai/thresh/internal/exec/contract"
	"github.com/steading-ai/thresh/internal/testsupport"
)

func events(kinds ...exec.EventKind) []exec.Event {
	out := make([]exec.Event, len(kinds))
	for i, k := range kinds {
		out[i] = exec.Event{EnvID: "e", Kind: k}
	}
	return out
}

var _ = Describe("CheckOrder", Label(testsupport.Unit, testsupport.Req(5)), func() {
	DescribeTable("accepts",
		func(kinds ...exec.EventKind) { Expect(contract.CheckOrder(events(kinds...))).To(Succeed()) },
		Entry("nothing"),
		Entry("a full life", exec.Launched, exec.Running, exec.Interrupted, exec.Exited, exec.Terminated),
		Entry("terminate while booting", exec.Launched, exec.Terminated),
		Entry("terminate before launch", exec.Terminated),
		Entry("a failed launch", exec.Failed, exec.Terminated),
		Entry("failure after launch", exec.Launched, exec.Failed),
		Entry("loss while booting", exec.Launched, exec.Lost, exec.Terminated),
		Entry("exit before the backend named the environment", exec.Exited, exec.Terminated),
		Entry("loss before launch", exec.Lost),
	)
	DescribeTable("refuses",
		func(want string, kinds ...exec.EventKind) {
			Expect(contract.CheckOrder(events(kinds...))).To(MatchError(ContainSubstring(want)))
		},
		Entry("running before launched", "running: before launched", exec.Running),
		Entry("a second launch", "launched: repeats", exec.Launched, exec.Launched),
		Entry("anything after terminated", "follows terminated", exec.Launched, exec.Terminated, exec.Running),
		Entry("failure after running", "failed: after running", exec.Launched, exec.Running, exec.Failed),
		Entry("running after exit", "follows exited", exec.Launched, exec.Exited, exec.Running),
		Entry("interruption before launch", "interrupted: before launched", exec.Interrupted),
		Entry("anything but terminated after loss", "follows lost", exec.Lost, exec.Launched),
		Entry("an unknown kind", "unknown kind", exec.EventKind("rebooted")),
	)
})
