package load_test

import (
	"context"
	"os"
	"time"

	. "github.com/onsi/ginkgo/v2"

	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/test/load/report"
)

// targetVar selects the control plane the suite loads: unset or "local"
// for a local stack of its own, "aws" for a deployment in AWS. Nothing
// else selects AWS, so a run reaches AWS only when told to.
const targetVar = "THRESH_LOAD_TARGET"

// target is the control plane a run loads. It holds what differs between
// a local stack and a deployment, so the scenarios and the monitor are
// the same for both.
type target interface {
	// up reaches the control plane, seeds test/load/testdata/config.yaml,
	// and leaves the fault proxy as every synthetic agent's edge, with no
	// rules. It registers its own teardown with DeferCleanup.
	up(ctx context.Context)
	// ctl is threshctl's arguments to run command with args against the
	// target, and ctlEnv what it adds to the environment.
	ctl(command string, args ...string) []string
	ctlEnv() []string
	// submit submits one build of the configuration's pipeline whose
	// steps are steps, each a YAML flow mapping, and returns its ID and
	// its jobs' IDs in steps' order.
	submit(ctx context.Context, pipeline string, steps []string) (string, []string)
	// buildState is a build's state, read at most each pollEvery.
	buildState(ctx context.Context, id string) state.BuildState
	// pollEvery is how often a scenario reads its builds' states.
	pollEvery() time.Duration
	// log is a job's whole stored log.
	log(ctx context.Context, job string) []byte
	// setFaults gives the fault proxy rules, a test/faultproxy rules file;
	// empty removes them.
	setFaults(ctx context.Context, rules string)
	// logs is whether lines can read the services' logs, which a
	// deployment keeps in CloudWatch, which the suite doesn't read.
	logs() bool
	// lines reads the JSON lines every replica of service logged, where
	// logs says it can.
	lines(ctx context.Context, service string) []report.Line
	// agentExchanges are the exchanges the synthetic agents reported, where
	// the agents run in the suite's process; nil where they don't.
	agentExchanges() []report.Exchange
	// hold is how long a job the scenarios run for d runs for: longer
	// than d where the target admits environments too slowly to hold
	// 200 at once with jobs of d.
	hold(d time.Duration) time.Duration
	// clockSkew is how far the control plane's clock is from the host's.
	clockSkew(ctx context.Context) time.Duration
	// err is why the target can no longer serve the run, if it can't.
	err() error
	// writeReport measures the scenarios and writes the target's report.
	writeReport(ctx context.Context, scenarios []report.Scenario)
}

// selectTarget returns the target targetVar names.
func selectTarget() target {
	GinkgoHelper()
	switch v := os.Getenv(targetVar); v {
	case "", "local":
		return newLocal()
	case "aws":
		return newAWS()
	default:
		Fail(targetVar + " must be unset, local or aws, not " + v)
	}
	return nil
}
