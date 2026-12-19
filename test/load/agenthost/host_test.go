package agenthost_test

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/aws/smithy-go"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	threshv1 "github.com/steading-ai/thresh/gen/thresh/v1"
	"github.com/steading-ai/thresh/internal/exec"
	"github.com/steading-ai/thresh/internal/exec/synthetic"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/test/load/agenthost"
	"github.com/steading-ai/thresh/test/load/report"
)

// envs is a deployment's environments, which a spec moves along.
type envs struct {
	mu    sync.Mutex
	live  map[string]agenthost.Env
	ended map[string]bool
	// fail answers the next lists with these errors, in order.
	fail []error
}

func (e *envs) set(env agenthost.Env) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.live[env.ID] = env
}

func (e *envs) end(id string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	delete(e.live, id)
	e.ended[id] = true
}

func (e *envs) Live(context.Context) ([]agenthost.Env, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if len(e.fail) > 0 {
		err := e.fail[0]
		e.fail = e.fail[1:]
		return nil, err
	}
	var out []agenthost.Env
	for _, env := range e.live {
		out = append(out, env)
	}
	return out, nil
}

func (e *envs) Ended(_ context.Context, id string) (bool, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.ended[id], nil
}

const booting = threshv1.EnvironmentState_ENVIRONMENT_STATE_BOOTING

// agents records the agents a spec's driver ran, and which it stopped.
type agents struct {
	mu      sync.Mutex
	ran     map[string][]exec.EnvSpec
	stopped map[string]bool
}

func (a *agents) runs(id string) []exec.EnvSpec {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.ran[id]
}

func (a *agents) isStopped(id string) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.stopped[id]
}

// run runs an agent until it is stopped.
func (a *agents) run(ctx context.Context, spec exec.EnvSpec, _ string) synthetic.Result {
	a.mu.Lock()
	a.ran[spec.ID] = append(a.ran[spec.ID], spec)
	a.mu.Unlock()
	<-ctx.Done()
	a.mu.Lock()
	a.stopped[spec.ID] = true
	a.mu.Unlock()
	return synthetic.Result{}
}

var _ = Describe("The load suite's agent host", Label(testsupport.Unit, testsupport.Req(36)), func() {
	BeforeEach(testsupport.ForbidNetwork)

	var (
		deployment *envs
		host       *agenthost.Host
		ag         *agents
	)

	BeforeEach(func() {
		deployment = &envs{live: map[string]agenthost.Env{}, ended: map[string]bool{}}
		// Each spec's driver records into its own, since a stopped agent's
		// goroutine may still be ending as the next spec starts.
		ag = &agents{ran: map[string][]exec.EnvSpec{}, stopped: map[string]bool{}}
		retrier := agenthost.NewRetrier()
		retrier.Wait = func(context.Context, time.Duration) error { return nil }
		driver := synthetic.NewDriver(synthetic.DriverOptions{
			Resolver: synthetic.ResolverFunc(func(_ context.Context, ref string) (string, error) { return "token for " + ref, nil }),
			Limits:   exec.Limits{Rate: 1000, Burst: 1000},
			Run:      ag.run,
		})
		DeferCleanup(driver.Close)
		host = &agenthost.Host{
			Envs: deployment, Driver: driver, Queues: map[string]string{"Q1": "a", "Q2": "b"},
			Endpoint: "http://127.0.0.1:1/v3", Every: time.Millisecond, Retrier: retrier, Log: slog.New(slog.DiscardHandler),
		}
	})

	runs := func(id string) []exec.EnvSpec { return ag.runs(id) }
	isStopped := func(id string) bool { return ag.isStopped(id) }

	It("starts one agent for each booting environment of its queues, however many times it is listed, and none for another queue's", func(ctx SpecContext) {
		deployment.set(agenthost.Env{ID: "E1", JobID: "J1", QueueID: "Q1", State: threshv1.EnvironmentState_ENVIRONMENT_STATE_PROVISIONING})
		deployment.set(agenthost.Env{ID: "E2", JobID: "J2", QueueID: "Q2", State: booting})
		deployment.set(agenthost.Env{ID: "E3", JobID: "J3", QueueID: "elsewhere", State: booting})
		Expect(host.Tick(ctx)).To(Succeed())
		Eventually(func() []exec.EnvSpec { return runs("E2") }).Should(ConsistOf(exec.EnvSpec{
			ID: "E2", JobID: "J2", Queue: "b", Endpoint: "http://127.0.0.1:1/v3", BootstrapCredential: "/thresh/env/E2/acquisition-token",
		}))
		Expect(runs("E1")).To(BeEmpty(), "an environment the backend hasn't launched has no token yet")

		deployment.set(agenthost.Env{ID: "E1", JobID: "J1", QueueID: "Q1", State: booting})
		deployment.set(agenthost.Env{ID: "E2", JobID: "J2", QueueID: "Q2", State: threshv1.EnvironmentState_ENVIRONMENT_STATE_BOUND})
		for range 3 {
			Expect(host.Tick(ctx)).To(Succeed())
		}
		Eventually(func() []exec.EnvSpec { return runs("E1") }).Should(HaveLen(1))
		Consistently(func() int { return len(runs("E1")) + len(runs("E2")) }).WithTimeout(50 * time.Millisecond).Should(Equal(2))
		Expect(runs("E3")).To(BeEmpty())
	})

	It("stops an environment's agent once the environment has ended, and not while it is only missing from a list", func(ctx SpecContext) {
		deployment.set(agenthost.Env{ID: "E1", JobID: "J1", QueueID: "Q1", State: booting})
		Expect(host.Tick(ctx)).To(Succeed())
		Eventually(func() []exec.EnvSpec { return runs("E1") }).Should(HaveLen(1))

		deployment.mu.Lock()
		delete(deployment.live, "E1")
		deployment.mu.Unlock()
		Expect(host.Tick(ctx)).To(Succeed())
		Consistently(func() bool { return isStopped("E1") }).WithTimeout(50 * time.Millisecond).Should(BeFalse())

		deployment.end("E1")
		Expect(host.Tick(ctx)).To(Succeed())
		Eventually(func() bool { return isStopped("E1") }).Should(BeTrue())
	})

	It("reports an environment whose token it can't read as failed", func(ctx SpecContext) {
		driver := synthetic.NewDriver(synthetic.DriverOptions{
			Resolver: synthetic.ResolverFunc(func(context.Context, string) (string, error) { return "", errors.New("AccessDeniedException") }),
			Run:      ag.run,
		})
		DeferCleanup(driver.Close)
		failed := make(chan exec.Event, 1)
		host.Driver, host.Failed = driver, func(ev exec.Event) { failed <- ev }
		deployment.set(agenthost.Env{ID: "E1", JobID: "J1", QueueID: "Q1", State: booting})
		runCtx, stop := context.WithCancel(ctx)
		DeferCleanup(stop)
		go func() { _ = host.Run(runCtx) }()
		Eventually(ctx, failed).Should(Receive(And(HaveField("EnvID", "E1"), HaveField("Reason", ContainSubstring("AccessDeniedException")))))
		Expect(runs("E1")).To(BeEmpty())
	})

	It("retries a throttled list and records each retry, and returns at once on an error no retry changes", func(ctx SpecContext) {
		deployment.set(agenthost.Env{ID: "E1", JobID: "J1", QueueID: "Q1", State: booting})
		deployment.fail = []error{connect.NewError(connect.CodeUnavailable, "429"), connect.NewError(connect.CodeResourceExhausted, "throttled")}
		Expect(host.Tick(ctx)).To(Succeed())
		Eventually(func() []exec.EnvSpec { return runs("E1") }).Should(HaveLen(1))
		Expect(host.Retrier.Retries()).To(HaveExactElements(
			HaveField("Retried", report.Retried{Call: "ListEnvironments", Reason: "unavailable"}),
			HaveField("Retried", report.Retried{Call: "ListEnvironments", Reason: "resource_exhausted"}),
		))

		deployment.fail = []error{connect.NewError(connect.CodeUnauthenticated, "no token")}
		Expect(host.Run(ctx)).To(MatchError(ContainSubstring("no token")))
	})
})

var _ = Describe("The load suite's retrier", Label(testsupport.Unit, testsupport.Req(36)), func() {
	BeforeEach(testsupport.ForbidNetwork)

	It("gives up once its budget has passed, with the last error", func(ctx SpecContext) {
		now := time.Date(2026, 12, 19, 0, 0, 0, 0, time.UTC)
		r := agenthost.NewRetrier()
		r.Now = func() time.Time { return now }
		r.Wait = func(_ context.Context, d time.Duration) error { now = now.Add(d); return nil }
		calls := 0
		err := r.Do(ctx, "GetBuild", func(context.Context) error {
			calls++
			return connect.NewError(connect.CodeUnavailable, "still throttled")
		})
		Expect(err).To(MatchError(ContainSubstring("still throttled")))
		Expect(calls).To(BeNumerically(">", 5))
		Expect(r.Retries()).To(HaveLen(calls - 1))
	})

	It("names no reason for an error a retry can't change", func() {
		Expect(agenthost.Reason(connect.NewError(connect.CodeInvalidArgument, "bad"))).To(BeEmpty())
		Expect(agenthost.Reason(errors.New("plain"))).To(BeEmpty())
		Expect(agenthost.Reason(connect.NewError(connect.CodeUnavailable, "503"))).To(Equal("unavailable"))
		Expect(agenthost.Reason(&smithy.GenericAPIError{Code: "ThrottlingException", Fault: smithy.FaultClient})).To(Equal("ThrottlingException"))
		Expect(agenthost.Reason(&smithy.GenericAPIError{Code: "InternalServerError", Fault: smithy.FaultServer})).To(Equal("InternalServerError"))
		Expect(agenthost.Reason(&smithy.GenericAPIError{Code: "ParameterNotFound", Fault: smithy.FaultClient})).To(BeEmpty())
	})
})
