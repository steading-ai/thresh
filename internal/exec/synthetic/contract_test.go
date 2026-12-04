package synthetic_test

import (
	"context"
	"errors"
	"net/http/httptest"
	"time"

	. "github.com/onsi/ginkgo/v2"

	"github.com/steading-ai/thresh/internal/exec"
	"github.com/steading-ai/thresh/internal/exec/contract"
	"github.com/steading-ai/thresh/internal/exec/fake"
	"github.com/steading-ai/thresh/internal/exec/synthetic"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// The credentials the contract's scenarios use: one whose token never
// arrives, one that can't be read, and one that can.
const (
	credBooting = "booting"
	credMissing = "missing"
	credOK      = "ok"
)

var (
	contractClock  *fake.Clock
	contractDriver *synthetic.Driver
	contractServer *httptest.Server
)

var _ = contract.Describe("synthetic",
	func(sink exec.Sink) exec.Backend {
		contractClock = fake.NewClock(time.Unix(0, 0))
		limits := exec.Limits{Rate: 2, Burst: 3}
		contractDriver = synthetic.NewDriver(synthetic.DriverOptions{
			Limits: limits, Now: contractClock.Now,
			Resolver: synthetic.ResolverFunc(func(ctx context.Context, ref string) (string, error) {
				switch ref {
				case credBooting:
					<-ctx.Done()
					return "", ctx.Err()
				case credMissing:
					return "", errors.New("no such parameter")
				}
				return "token", nil
			}),
			// The agent runs until its environment is terminated.
			Run: func(ctx context.Context, _ exec.EnvSpec, _ string) synthetic.Result {
				<-ctx.Done()
				return synthetic.Result{}
			},
		})
		contractServer = httptest.NewServer(contractDriver.Handler())
		return synthetic.NewBackend(synthetic.BackendOptions{URL: contractServer.URL, Limits: limits}, sink)
	},
	contract.Options{
		Spec: func(_ exec.Backend, id string, s contract.Scenario) exec.EnvSpec {
			cred := credOK
			switch s {
			case contract.StaysBooting:
				cred = credBooting
			case contract.FailsToLaunch:
				cred = credMissing
			}
			return exec.EnvSpec{ID: id, JobID: "job-" + id, Queue: "synthetic", Endpoint: "http://edge/v3", BootstrapCredential: cred}
		},
		Close: func(b exec.Backend) {
			b.(*synthetic.Backend).Close()
			contractDriver.Close()
			contractServer.Close()
		},
		Advance: func(d time.Duration) { contractClock.Advance(d) },
		Labels:  Labels{testsupport.Unit, testsupport.Req(36)},
	},
)
