package load_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/testkit"
	"go.yaml.in/yaml/v3"

	threshv1 "github.com/steading-ai/thresh/gen/thresh/v1"
	"github.com/steading-ai/thresh/gen/thresh/v1/threshv1connect"
	"github.com/steading-ai/thresh/internal/adapters/acquisition"
	"github.com/steading-ai/thresh/internal/adapters/lambdaquota"
	"github.com/steading-ai/thresh/internal/api/resource"
	"github.com/steading-ai/thresh/internal/creds/apitoken"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/state"
	backend "github.com/steading-ai/thresh/internal/exec"
	"github.com/steading-ai/thresh/internal/exec/synthetic"
	"github.com/steading-ai/thresh/test/load/agenthost"
	"github.com/steading-ai/thresh/test/load/report"
)

// The variables that point AWS mode at a deployment, as test/aws names
// them. AWS mode needs every one.
const (
	// profileVar names the local AWS profile that reaches the
	// deployment's account, with its Region.
	profileVar = "THRESH_AWS_PROFILE"
	// endpointVar is the native API's base URL, the deployment's
	// endpoints.api output; the edge is its /v3.
	endpointVar = "THRESH_AWS_ENDPOINT"
	// tableVar is the deployment's table, its name.
	tableVar = "THRESH_AWS_TABLE"
)

// Polling a deployment: a build's state is read every buildPollMin at
// first, and half as often each time it hasn't changed, down to every
// buildPollMax, so 20 builds' polls stay a few calls a second; the
// environments are listed every envPollEvery.
const (
	buildPollMin = 5 * time.Second
	buildPollMax = 30 * time.Second
	envPollEvery = 3 * time.Second
)

// awsTarget is a deployment in AWS whose backend is fake, such as the
// sandbox: its environments run nothing, so the suite runs each one's
// synthetic agent on this machine (agenthost), through a fault proxy of
// its own in front of the deployment's edge. It seeds the configuration
// under names of its own and removes it at the end, and reads the
// deployment through the native API and threshctl -aws.
type awsTarget struct {
	profile, endpoint, table string
	// run names everything the target creates.
	run string

	bearer   string
	capacity threshv1connect.CapacityServiceClient
	ops      threshv1connect.OperatorServiceClient
	builds   threshv1connect.BuildServiceClient
	logs     threshv1connect.LogServiceClient

	retrier *agenthost.Retrier
	// submitted are the builds of every scenario, which the teardown
	// ends; polls the state each was last read in.
	submitted []string
	polls     map[string]*buildPoll
	requests  int

	// proxy is the fault proxy's address, and control its control API's.
	proxy, control string

	// lambda is the account's Lambda concurrency when the run began.
	lambda report.Concurrency

	mu        sync.Mutex
	exchanges []report.Exchange
	// hostErr is the first reason the agent host couldn't serve the run.
	hostErr error
}

type buildPoll struct {
	state state.BuildState
	next  time.Time
	every time.Duration
}

// overriding are the variables that would have the AWS SDK use something
// other than the profile, as the aws suite clears them
// (test/aws/aws_suite_test.go).
func overriding(env []string) []string {
	var out []string
	for _, kv := range env {
		k, _, _ := strings.Cut(kv, "=")
		switch k {
		case "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN",
			"AWS_WEB_IDENTITY_TOKEN_FILE", "AWS_ROLE_ARN", "AWS_ROLE_SESSION_NAME",
			"AWS_REGION", "AWS_DEFAULT_REGION":
			out = append(out, k)
			continue
		}
		if strings.HasPrefix(k, "AWS_ENDPOINT_URL") || strings.HasPrefix(k, "AWS_CONTAINER_CREDENTIALS_") || strings.HasPrefix(k, "AWS_CONTAINER_AUTHORIZATION_TOKEN") {
			out = append(out, k)
		}
	}
	return out
}

func newAWS() *awsTarget {
	GinkgoHelper()
	a := &awsTarget{
		profile: os.Getenv(profileVar), endpoint: strings.TrimSuffix(os.Getenv(endpointVar), "/"), table: os.Getenv(tableVar),
		run: testkit.RunName("thresh-load"), retrier: agenthost.NewRetrier(), polls: map[string]*buildPoll{},
	}
	var missing []string
	for k, v := range map[string]string{profileVar: a.profile, endpointVar: a.endpoint, tableVar: a.table} {
		if v == "" {
			missing = append(missing, k)
		}
	}
	if len(missing) > 0 {
		slices.Sort(missing)
		Fail(fmt.Sprintf("%s=aws needs %s, %s and %s; %v unset (docs/development.md, \"Load\")", targetVar, profileVar, endpointVar, tableVar, missing))
	}
	Expect(a.endpoint).To(HavePrefix("https://"), "%s must be the deployment's native API URL, its endpoints.api output", endpointVar)
	// The AWS SDK in this process (acquisition.Reader) and in threshctl
	// reaches AWS with the profile alone.
	for _, k := range overriding(os.Environ()) {
		Expect(os.Unsetenv(k)).To(Succeed())
	}
	Expect(os.Setenv("AWS_PROFILE", a.profile)).To(Succeed())

	c := connect.NewClient(connecthttp.NewTransport(&http.Client{Timeout: time.Minute}, a.endpoint))
	a.capacity = threshv1connect.NewCapacityServiceClient(c)
	a.ops, a.builds, a.logs = threshv1connect.NewOperatorServiceClient(c), threshv1connect.NewBuildServiceClient(c), threshv1connect.NewLogServiceClient(c)
	return a
}

// as returns ctx carrying the operator token.
func (a *awsTarget) as(ctx context.Context) context.Context {
	ctx, info := connect.NewClientContext(ctx)
	info.RequestHeader().Set("Authorization", "Bearer "+a.bearer)
	return ctx
}

// call calls f through the retrier, failing the spec on an error no
// retry changed.
func (a *awsTarget) call(ctx context.Context, name string, f func(ctx context.Context) error) {
	GinkgoHelper()
	err := a.retrier.Do(ctx, name, func(ctx context.Context) error { return f(a.as(ctx)) })
	// Only the message: Gomega would print the whole error value.
	if err != nil {
		Fail(fmt.Sprintf("%s: %v", name, err))
	}
}

func (a *awsTarget) up(ctx context.Context) {
	GinkgoHelper()
	By("reading the account's Lambda concurrency, which the run shares")
	lambda, err := lambdaquota.Open(ctx)
	if err != nil {
		Fail(err.Error())
	}
	var c lambdaquota.Concurrency
	if err := a.retrier.Do(ctx, "lambda:GetAccountSettings", func(ctx context.Context) (err error) {
		c, err = lambdaquota.Read(ctx, lambda)
		return err
	}); err != nil {
		Fail(err.Error())
	}
	a.lambda = report.Concurrency{Total: c.Total, Unreserved: c.Unreserved}
	AddReportEntry("Lambda concurrency", fmt.Sprintf("%d, %d unreserved", c.Total, c.Unreserved))

	By("bootstrapping an operator token")
	DeferCleanup(a.revokeToken, NodeTimeout(2*time.Minute))
	a.bearer = strings.TrimSpace(string(threshctl(ctx, "token", "-scopes", "operate", "-description", a.run)))
	// Never matched against the bearer itself, so a failure can't print
	// it.
	Expect(strings.HasPrefix(a.bearer, apitoken.Prefix)).To(BeTrue(), "threshctl printed something other than a native API token")

	By("seeding the configuration under the run's names")
	var global *int32
	var spending *int64
	a.call(ctx, "GetLimits", func(ctx context.Context) error {
		res, err := a.capacity.GetLimits(ctx, &threshv1.GetLimitsRequest{})
		for _, l := range res.GetLimits() {
			if l.GetScope() == threshv1.LimitScope_LIMIT_SCOPE_GLOBAL && l.MaxEnvironments != nil {
				global = new(l.GetMaxEnvironments())
			}
		}
		return err
	})
	a.call(ctx, "GetSpendingEstimate", func(ctx context.Context) error {
		res, err := a.capacity.GetSpendingEstimate(ctx, &threshv1.GetSpendingEstimateRequest{})
		spending = res.GetEstimate().LimitMicros
		return err
	})
	DeferCleanup(a.unseed, global, NodeTimeout(10*time.Minute))
	threshctl(ctx, "seed", a.config(spending))
	queues := a.queues(ctx)

	By("starting the fault proxy in front of the deployment's edge")
	a.startFaultProxy(ctx)

	By("hosting a synthetic agent for each environment the deployment provisions")
	reader, err := acquisition.OpenReader(ctx)
	if err != nil {
		Fail(err.Error())
	}
	log := slog.New(slog.NewTextHandler(GinkgoWriter, &slog.HandlerOptions{Level: slog.LevelWarn}))
	client := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 256, IdleConnTimeout: 90 * time.Second}}
	driver := synthetic.NewDriver(synthetic.DriverOptions{
		Resolver: agenthost.Resolver{Reader: reader, Retrier: a.retrier},
		// The deployment's backend paces the environments; the driver
		// starts each as soon as the host finds it.
		Limits: backend.Limits{Rate: 1000, Burst: 1000},
		Log:    log,
		Run: func(ctx context.Context, spec backend.EnvSpec, token string) synthetic.Result {
			agent := &synthetic.Agent{
				Endpoint: spec.Endpoint, Token: token, JobID: spec.JobID, Queue: spec.Queue, Name: "synthetic-" + spec.ID,
				Client: client, Log: log.With("env_id", spec.ID, "job_id", spec.JobID), Observe: a.observe,
			}
			return agent.Run(ctx)
		},
	})
	h := &agenthost.Host{
		Envs: agenthost.Native{Ops: a.ops, As: a.as}, Driver: driver, Queues: queues,
		Endpoint: "http://" + a.proxy + "/v3", Every: envPollEvery, Retrier: a.retrier, Log: log,
		Failed: func(ev backend.Event) {
			a.fail(fmt.Errorf("environment %s failed: %s", ev.EnvID, ev.Reason))
		},
	}
	hostCtx, stopHost := context.WithCancel(context.WithoutCancel(ctx))
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		if err := h.Run(hostCtx); err != nil {
			a.fail(fmt.Errorf("the agent host stopped: %w", err))
		}
	}()
	DeferCleanup(func() {
		stopHost()
		<-stopped
		driver.Close()
	})
	// Runs first: the agents run on while the run's builds end.
	DeferCleanup(a.endBuilds, NodeTimeout(endBuildsBudget+time.Minute))
}

// config writes the configuration the target seeds: config.yaml with the
// cluster and every pipeline named after the run, so nothing the
// deployment already holds is changed or removed, and the deployment's
// spending limit kept, since seeding sets the global limits whole. Its
// queues name no backend, so they run on the deployment's default, which
// must be fake: config.yaml's synthetic backend is the local stack's
// load driver, which no deployment reaches. The images stay "synthetic",
// which the fake backend doesn't read.
func (a *awsTarget) config(spending *int64) string {
	GinkgoHelper()
	f, err := config.Load(filepath.Join(root, "test", "load", "testdata", "config.yaml"))
	Expect(err).NotTo(HaveOccurred())
	f.Global.SpendingMicros = spending
	Expect(f.Clusters).To(HaveLen(1))
	cluster := f.Clusters[0].Name
	f.Clusters[0].Name = a.run
	for i := range f.Clusters[0].Queues {
		f.Clusters[0].Queues[i].Backend = ""
	}
	for i, p := range f.Pipelines {
		Expect(p.Cluster).To(Equal(cluster))
		f.Pipelines[i].Slug, f.Pipelines[i].Cluster = a.slug(p.Slug), a.run
	}
	data, err := yaml.Marshal(f)
	Expect(err).NotTo(HaveOccurred())
	_, err = config.Parse(data)
	Expect(err).NotTo(HaveOccurred(), "the configuration AWS mode seeds")
	path := filepath.Join(bin, "config-aws.yaml")
	Expect(os.WriteFile(path, data, 0o600)).To(Succeed())
	return path
}

// slug is the deployed slug of the configuration's pipeline.
func (a *awsTarget) slug(pipeline string) string { return a.run + "-" + pipeline }

// cluster finds the run's cluster, "" when it doesn't exist.
func (a *awsTarget) cluster(ctx context.Context) string {
	GinkgoHelper()
	id, page := "", ""
	for {
		var res *threshv1.ListClustersResponse
		a.call(ctx, "ListClusters", func(ctx context.Context) (err error) {
			res, err = a.ops.ListClusters(ctx, &threshv1.ListClustersRequest{PageSize: 100, PageToken: page})
			return err
		})
		for _, c := range res.GetClusters() {
			if c.GetName() == a.run {
				id = c.GetClusterId()
			}
		}
		if page = res.GetNextPageToken(); page == "" || id != "" {
			return id
		}
	}
}

// queues are the keys of the run's queues, by ID.
func (a *awsTarget) queues(ctx context.Context) map[string]string {
	GinkgoHelper()
	cluster := a.cluster(ctx)
	Expect(cluster).NotTo(BeEmpty(), "the seeded cluster %s", a.run)
	out := map[string]string{}
	page := ""
	for {
		var res *threshv1.ListQueuesResponse
		a.call(ctx, "ListQueues", func(ctx context.Context) (err error) {
			res, err = a.ops.ListQueues(ctx, &threshv1.ListQueuesRequest{ClusterId: cluster, PageSize: 100, PageToken: page})
			return err
		})
		for _, q := range res.GetQueues() {
			out[q.GetQueueId()] = q.GetKey()
		}
		if page = res.GetNextPageToken(); page == "" {
			break
		}
	}
	Expect(out).To(HaveLen(3), "the seeded queues")
	return out
}

// freeAddr is a loopback address with a port nothing listens on.
func freeAddr() string {
	GinkgoHelper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	Expect(err).NotTo(HaveOccurred())
	addr := l.Addr().String()
	Expect(l.Close()).To(Succeed())
	return addr
}

// startFaultProxy runs test/faultproxy on this machine, forwarding to the
// deployment, with no rules. It records no job versions: a deployment
// has no development route to read them from.
func (a *awsTarget) startFaultProxy(ctx context.Context) {
	GinkgoHelper()
	dir := filepath.Join(bin, "host")
	goBuild(ctx, dir, nil, "./test/faultproxy")
	a.proxy, a.control = freeAddr(), freeAddr()
	cmd := exec.Command(filepath.Join(dir, "faultproxy"))
	cmd.Env = append(os.Environ(), "UPSTREAM="+a.endpoint, "LISTEN="+a.proxy, "CONTROL_ADDR="+a.control)
	cmd.Stdout, cmd.Stderr = GinkgoWriter, GinkgoWriter
	Expect(cmd.Start()).To(Succeed())
	DeferCleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	Eventually(ctx, func() error {
		res, err := http.Get("http://" + a.control + "/hits")
		if err == nil {
			_ = res.Body.Close()
		}
		return err
	}).WithTimeout(30*time.Second).WithPolling(200*time.Millisecond).Should(Succeed(), "the fault proxy's control API")
}

func (a *awsTarget) setFaults(ctx context.Context, rules string) {
	GinkgoHelper()
	method := http.MethodPut
	if rules == "" {
		method = http.MethodDelete
	}
	r, err := http.NewRequestWithContext(ctx, method, "http://"+a.control+"/rules", strings.NewReader(rules))
	Expect(err).NotTo(HaveOccurred())
	res, err := http.DefaultClient.Do(r)
	Expect(err).NotTo(HaveOccurred())
	_ = res.Body.Close()
	Expect(res.StatusCode).To(Equal(http.StatusOK), "fault proxy rules")
}

func (a *awsTarget) observe(x synthetic.Exchange) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.exchanges = append(a.exchanges, report.Exchange{Op: x.Op, Sent: x.Sent, Took: x.Took, Status: x.Status})
}

func (a *awsTarget) ctl(command string, args ...string) []string {
	return append([]string{"-aws", command, "-table", a.table}, args...)
}

func (a *awsTarget) ctlEnv() []string { return nil }

// submit labels each step with its index, since the native API answers a
// submission with the build alone, and reads the jobs back by label.
func (a *awsTarget) submit(ctx context.Context, pipeline string, steps []string) (string, []string) {
	GinkgoHelper()
	labelled := make([]string, len(steps))
	for i, s := range steps {
		Expect(s).To(HavePrefix("{"), "a step as a YAML flow mapping")
		labelled[i] = fmt.Sprintf("{label: %q, %s", stepLabel(i), s[1:])
	}
	a.requests++
	req := &threshv1.SubmitBuildRequest{
		PipelineSlug: a.slug(pipeline), Message: "the load suite's AWS mode", PipelineYaml: stepsYAML(labelled),
		// A retry of a submission whose answer was lost repeats it.
		RequestId: fmt.Sprintf("%s-%d", a.run, a.requests),
	}
	var build string
	a.call(ctx, "SubmitBuild", func(ctx context.Context) error {
		res, err := a.builds.SubmitBuild(ctx, req)
		build = res.GetBuild().GetBuildId()
		return err
	})
	a.submitted = append(a.submitted, build)
	byLabel := map[string]string{}
	a.call(ctx, "GetBuildGraph", func(ctx context.Context) error {
		res, err := a.builds.GetBuildGraph(ctx, &threshv1.GetBuildGraphRequest{BuildId: build})
		for _, j := range res.GetJobs() {
			byLabel[j.GetLabel()] = j.GetJobId()
		}
		return err
	})
	jobs := make([]string, len(steps))
	for i := range steps {
		jobs[i] = byLabel[stepLabel(i)]
		Expect(jobs[i]).NotTo(BeEmpty(), "build %s's job for step %d", build, i)
	}
	return build, jobs
}

func stepLabel(i int) string { return fmt.Sprintf("step %03d", i) }

// buildState reads a build's state, unless it was read less than its
// poll interval ago, which doubles while the state stays the same.
func (a *awsTarget) buildState(ctx context.Context, id string) state.BuildState {
	GinkgoHelper()
	p, ok := a.polls[id]
	if !ok {
		p = &buildPoll{every: buildPollMin}
		a.polls[id] = p
	}
	if time.Now().Before(p.next) {
		return p.state
	}
	var s state.BuildState
	a.call(ctx, "GetBuild", func(ctx context.Context) error {
		res, err := a.builds.GetBuild(ctx, &threshv1.GetBuildRequest{BuildId: id})
		s = resource.BuildStateOf(res.GetBuild().GetState())
		return err
	})
	if s == p.state {
		p.every = min(2*p.every, buildPollMax)
	} else {
		p.every = buildPollMin
	}
	p.state, p.next = s, time.Now().Add(p.every)
	return s
}

func (a *awsTarget) pollEvery() time.Duration { return buildPollMin }

// log is a job's whole log as the native API reads it.
func (a *awsTarget) log(ctx context.Context, job string) []byte {
	GinkgoHelper()
	var out []byte
	for {
		var page []byte
		a.call(ctx, "GetLog", func(ctx context.Context) error {
			res, err := a.logs.GetLog(ctx, &threshv1.GetLogRequest{JobId: job, Offset: int64(len(out))})
			page = res.GetContent()
			return err
		})
		if len(page) == 0 {
			return out
		}
		out = append(out, page...)
	}
}

func (a *awsTarget) lines(context.Context, string) ([]report.Line, bool) { return nil, false }

// clockSkew is how far the deployment's clock is from the host's, by
// the Date header of the custom domain's answer.
func (a *awsTarget) clockSkew(ctx context.Context) time.Duration {
	GinkgoHelper()
	return dateSkew(ctx, a.endpoint+"/")
}

func (a *awsTarget) err() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.hostErr
}

// fail keeps the first reason the agent host can't serve the run.
func (a *awsTarget) fail(err error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.hostErr == nil {
		a.hostErr = err
	}
}

// writeReport measures every scenario that ran from what this process
// saw, and writes docs/load/report-aws.md.
func (a *awsTarget) writeReport(ctx context.Context, scenarios []report.Scenario) {
	GinkgoHelper()
	a.mu.Lock()
	xs := append([]report.Exchange(nil), a.exchanges...)
	a.mu.Unlock()
	retries := a.retrier.Retries()
	ms := make([]report.Measurements, len(scenarios))
	for i, sc := range scenarios {
		ms[i] = report.MeasureClient(sc, xs, retries)
	}
	h := report.Header{
		Commit: commit(ctx), At: time.Now(),
		Machine: fmt.Sprintf("the deployment at %s, table `%s`, from %s", a.endpoint, a.table, host(ctx)),
		Command: targetVar + "=aws go tool ginkgo --label-filter=load ./test/load",
		Lambda:  &a.lambda,
	}
	f, err := os.Create(filepath.Join(root, "docs", "load", "report-aws.md"))
	Expect(err).NotTo(HaveOccurred())
	defer func() { Expect(f.Close()).To(Succeed()) }()
	Expect(report.RenderAWS(f, h, ms)).To(Succeed())
}

// endBuildsBudget is how long the teardown waits for the run's builds to
// end once canceled: a job an agent holds ends only once its termination
// grace passes.
var endBuildsBudget = config.DefaultDeadlines[state.TerminationGraceTimer] + 3*time.Minute

// endBuilds cancels every build of the run that hasn't ended, and waits
// until each has.
func (a *awsTarget) endBuilds(ctx SpecContext) {
	if a.bearer == "" {
		return
	}
	var errs []error
	for _, id := range a.submitted {
		errs = append(errs, a.retrier.Do(ctx, "CancelBuild", func(ctx context.Context) error {
			res, err := a.builds.GetBuild(a.as(ctx), &threshv1.GetBuildRequest{BuildId: id})
			if err != nil || state.Build.Terminal(resource.BuildStateOf(res.GetBuild().GetState())) {
				return err
			}
			_, err = a.builds.CancelBuild(a.as(ctx), &threshv1.CancelBuildRequest{BuildId: id, RequestId: a.run + "-cancel-" + id})
			if connect.CodeOf(err) == connect.CodeFailedPrecondition {
				return nil
			}
			return err
		}))
	}
	for _, id := range a.submitted {
		errs = append(errs, until(ctx, endBuildsBudget, func() error {
			res, err := a.builds.GetBuild(a.as(ctx), &threshv1.GetBuildRequest{BuildId: id})
			switch {
			case err != nil:
				return err
			case !state.Build.Terminal(resource.BuildStateOf(res.GetBuild().GetState())):
				return fmt.Errorf("build %s is still %s", id, res.GetBuild().GetState())
			}
			return nil
		}))
	}
	Expect(errors.Join(errs...)).NotTo(HaveOccurred(), "ending the run's builds")
}

// unseed removes the pipelines, queues and cluster the run seeded, and
// sets the global environment limit back to global, the deployment's
// before the run.
func (a *awsTarget) unseed(ctx SpecContext, global *int32) {
	if a.bearer == "" {
		return
	}
	var errs []error
	for _, p := range []string{"load-1", "load-2", "load-3", "load-4", "load-5", "load-6"} {
		errs = append(errs, until(ctx, time.Minute, func() error {
			_, err := a.ops.DeletePipeline(a.as(ctx), &threshv1.DeletePipelineRequest{Slug: a.slug(p)})
			return gone(err)
		}))
	}
	if cluster := a.cluster(ctx); cluster != "" {
		var queues []string
		errs = append(errs, until(ctx, time.Minute, func() error {
			res, err := a.ops.ListQueues(a.as(ctx), &threshv1.ListQueuesRequest{ClusterId: cluster, PageSize: 100})
			for _, q := range res.GetQueues() {
				queues = append(queues, q.GetQueueId())
			}
			return err
		}))
		for _, q := range queues {
			// The queue is refused while its environments live.
			errs = append(errs, until(ctx, 4*time.Minute, func() error {
				_, err := a.ops.DeleteQueue(a.as(ctx), &threshv1.DeleteQueueRequest{QueueId: q})
				return gone(err)
			}))
		}
		errs = append(errs, until(ctx, time.Minute, func() error {
			_, err := a.ops.DeleteCluster(a.as(ctx), &threshv1.DeleteClusterRequest{ClusterId: cluster})
			return gone(err)
		}))
	}
	if global != nil {
		errs = append(errs, until(ctx, time.Minute, func() error {
			_, err := a.ops.SetLimits(a.as(ctx), &threshv1.SetLimitsRequest{Limits: []*threshv1.Limit{{Scope: threshv1.LimitScope_LIMIT_SCOPE_GLOBAL, MaxEnvironments: global}}})
			return err
		}))
	}
	Expect(errors.Join(errs...)).NotTo(HaveOccurred(), "removing what the run seeded")
}

// revokeToken revokes the run's operator token.
func (a *awsTarget) revokeToken(ctx SpecContext) {
	if a.bearer == "" {
		return
	}
	var token string
	Expect(until(ctx, time.Minute, func() error {
		page := ""
		for {
			res, err := a.ops.ListTokens(a.as(ctx), &threshv1.ListTokensRequest{PageSize: 100, PageToken: page})
			if err != nil {
				return err
			}
			for _, t := range res.GetTokens() {
				if t.GetDescription() == a.run {
					token = t.GetTokenId()
				}
			}
			if page = res.GetNextPageToken(); page == "" || token != "" {
				break
			}
		}
		if token == "" {
			// ListTokens reads an eventually consistent index.
			return errors.New("the run's token isn't listed yet")
		}
		_, err := a.ops.RevokeToken(a.as(ctx), &threshv1.RevokeTokenRequest{TokenId: token})
		return err
	})).To(Succeed(), "revoking the run's token")
}

// gone is err, or nil when it says the thing to delete doesn't exist.
func gone(err error) error {
	if connect.CodeOf(err) == connect.CodeNotFound {
		return nil
	}
	return err
}

// until calls f every few seconds until it succeeds, fails in a way no
// retry changes, or budget passes or ctx is done, and returns its last
// error. Unlike the retrier, it retries a refusal for a state that may
// pass, such as a queue whose environments still live.
func until(ctx context.Context, budget time.Duration, f func() error) error {
	deadline := time.Now().Add(budget)
	for {
		err := f()
		switch connect.CodeOf(err) {
		case connect.CodeUnauthenticated, connect.CodePermissionDenied, connect.CodeInvalidArgument:
			return err
		}
		if err == nil || time.Now().After(deadline) {
			return err
		}
		select {
		case <-ctx.Done():
			return errors.Join(err, ctx.Err())
		case <-time.After(3 * time.Second):
		}
	}
}
