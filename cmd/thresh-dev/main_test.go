package main

import (
	"bytes"
	"context"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/creds/apitoken"
	"github.com/steading-ai/thresh/internal/creds/apitoken/apitokentest"
	"github.com/steading-ai/thresh/internal/devroute"
	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/logs"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/pipeline/dag"
	"github.com/steading-ai/thresh/internal/testsupport"
)

type submitted struct{}

func (submitted) Submit(context.Context, build.Submission) (build.Submitted, error) {
	return build.Submitted{BuildID: "b1", Number: 1, JobIDs: []string{"j1"}}, nil
}

// running is a build whose one job writes its log in two parts and ends
// once both are read.
type running struct {
	mu    sync.Mutex
	reads int
}

func (r *running) Snapshot(context.Context, string) (build.Snapshot, error) {
	j, err := r.Job(context.Background(), "j1")
	bs := state.BuildRunning
	if j.State == state.JobFinished {
		bs = state.BuildPassed
	}
	return build.Snapshot{BuildID: "b1", State: bs, Graph: &dag.Graph{Nodes: []dag.Node{{ID: 0}}}, Jobs: map[dag.ID][]build.Job{0: {j}}}, err
}

func (r *running) Job(context.Context, string) (build.Job, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.reads >= 3 {
		return build.Job{ID: "j1", State: state.JobFinished, ExitStatus: "0"}, nil
	}
	return build.Job{ID: "j1", State: state.JobRunning}, nil
}

func (r *running) Read(_ context.Context, _ string, from, _ uint64) (logs.Page, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.reads++
	log := "one\n"
	if r.reads >= 3 {
		log = "one\ntwo\n"
	}
	data := []byte(log)[from:]
	next := from + uint64(len(data))
	return logs.Page{Data: data, Next: next, Length: uint64(len(log)), Cursor: "at-" + strconv.FormatUint(next, 10)}, nil
}

// ReadFrom resumes at the offset a cursor of Read names.
func (r *running) ReadFrom(ctx context.Context, jobID, cursor string, limit uint64) (logs.Page, error) {
	from, err := strconv.ParseUint(strings.TrimPrefix(cursor, "at-"), 10, 64)
	if err != nil {
		return logs.Page{}, logs.ErrCursor
	}
	return r.Read(ctx, jobID, from, limit)
}

// acted records what the route was asked to cancel and unblock; b1 is
// the only build.
type acted struct {
	mu    sync.Mutex
	calls []string
}

func (a *acted) record(s string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.calls = append(a.calls, s)
}

func (a *acted) CancelBuild(_ context.Context, id string, by build.Cancel, _ build.Receipt[state.BuildState]) error {
	if id != "b1" {
		return build.ErrNotFound
	}
	a.record("build " + id + ": " + by.Reason)
	return nil
}

func (a *acted) CancelJob(_ context.Context, id string, by build.Cancel) error {
	a.record("job " + id + ": " + by.Reason)
	return nil
}

func (a *acted) Unblock(_ context.Context, id string, values map[string]string, _ build.Receipt[string]) error {
	a.record("unblock " + id + " " + values["release"] + " " + values["notes"])
	return nil
}

var _ = Describe("thresh-dev", Label(testsupport.Unit, testsupport.Req(30), testsupport.Op("pipeline.upload")), func() {
	var (
		env map[string]string
		r   *running
		a   *acted
	)

	BeforeEach(func() {
		r, a = &running{}, &acted{}
		h := &devroute.Handler{Token: DefaultToken, Submitter: submitted{}, Builds: r, Logs: r, Canceler: a, Unblocker: a}
		srv := httptest.NewServer(h.Routes())
		DeferCleanup(srv.Close)
		env = map[string]string{"THRESH_GATEWAY_URL": srv.URL}
	})

	cli := func(ctx context.Context, args ...string) (int, string, string) {
		var out, errOut bytes.Buffer
		code := run(ctx, args, func(k string) string { return env[k] }, &out, &errOut)
		return code, out.String(), errOut.String()
	}

	It("submits a pipeline file and prints the build's ID", func(ctx SpecContext) {
		code, out, errOut := cli(ctx, "submit", "../../testdata/one-step.yml")
		Expect(code).To(BeZero(), errOut)
		Expect(out).To(Equal("b1\n"))
	})

	It("follows a job's log until the job ends, missing nothing written before its finish", func(ctx SpecContext) {
		code, out, errOut := cli(ctx, "logs", "-follow", "j1")
		Expect(code).To(BeZero(), errOut)
		Expect(out).To(Equal("one\ntwo\n"))
	})

	It("waits for a build to end and prints its jobs", func(ctx SpecContext) {
		go func() {
			defer GinkgoRecover()
			_, _, _ = cli(ctx, "logs", "-follow", "j1")
		}()
		code, out, errOut := cli(ctx, "wait", "b1")
		Expect(code).To(BeZero(), errOut)
		Expect(out).To(Equal("build b1 passed\n  job j1 finished exit 0\n"))
	})

	It("names the route's refusal", func(ctx SpecContext) {
		env["THRESH_DEV_TOKEN"] = "wrong"
		code, _, errOut := cli(ctx, "status", "b1")
		Expect(code).To(Equal(1))
		Expect(errOut).To(ContainSubstring("401"))
	})

	It("bootstraps one operator token, printed once and stored only as its hash", Label(testsupport.Req(31), testsupport.Req(27)), func(ctx SpecContext) {
		store := &apitokentest.Memory{}
		tokens := &apitoken.Service{Store: store, NewID: func() string { return "tok" }}
		DeferCleanup(func(open func(context.Context, func(string) string) (*apitoken.Service, error)) { openTokens = open }, openTokens)
		openTokens = func(context.Context, func(string) string) (*apitoken.Service, error) { return tokens, nil }
		code, out, errOut := cli(ctx, "bootstrap-token", "-scopes", "operate")
		Expect(code).To(BeZero(), errOut)
		bearer := strings.TrimSpace(out)
		Expect(bearer).To(HavePrefix(apitoken.Prefix))
		Expect(strings.Count(out, "\n")).To(Equal(1))
		t, err := tokens.Verify(ctx, bearer)
		Expect(err).NotTo(HaveOccurred())
		Expect(t.Scope).To(Equal(apitoken.Operate))
		code, _, _ = cli(ctx, "bootstrap-token", "-scopes", "admin")
		Expect(code).To(Equal(2))
	})

	It("bootstraps only into a stack's DynamoDB on a loopback address, never AWS", Label(testsupport.Req(31)), func() {
		for _, ok := range []string{"http://127.0.0.1:8000", "http://localhost:49152", "http://[::1]:8000"} {
			Expect(localEndpoint(ok)).To(Equal(ok))
		}
		for _, bad := range []string{"", "https://dynamodb.us-east-1.amazonaws.com", "http://10.0.0.5:8000", "not a url"} {
			_, err := localEndpoint(bad)
			Expect(err).To(HaveOccurred(), "%q", bad)
		}
	})

	It("cancels a build, or the job an ID names when no build has it", Label(testsupport.Req(22)), func(ctx SpecContext) {
		code, out, errOut := cli(ctx, "cancel", "-reason", "superseded", "b1")
		Expect(code).To(BeZero(), errOut)
		Expect(out).To(Equal("canceled b1\n"))
		code, _, errOut = cli(ctx, "cancel", "j1")
		Expect(code).To(BeZero(), errOut)
		Expect(a.calls).To(Equal([]string{"build b1: superseded", "job j1: "}))
	})

	It("unblocks a job with fields given before or after it", func(ctx SpecContext) {
		code, out, errOut := cli(ctx, "unblock", "j1", "-field", "release=v1", "--field", "notes=a=b")
		Expect(code).To(BeZero(), errOut)
		Expect(out).To(Equal("unblocked j1\n"))
		code, _, errOut = cli(ctx, "unblock", "-field", "release=v2", "j1")
		Expect(code).To(BeZero(), errOut)
		Expect(a.calls).To(Equal([]string{"unblock j1 v1 a=b", "unblock j1 v2 "}))
		code, _, _ = cli(ctx, "unblock", "j1", "-field", "novalue")
		Expect(code).To(Equal(2))
	})
})
