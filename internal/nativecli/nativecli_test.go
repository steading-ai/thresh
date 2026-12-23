package nativecli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/cli"
	"github.com/steading-ai/workshop/rpcerror"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	threshv1 "github.com/steading-ai/thresh/gen/thresh/v1"
	"github.com/steading-ai/thresh/gen/thresh/v1/threshv1connect"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// run runs thresh with args and env, and returns its exit code, stdout and
// stderr.
func run(env map[string]string, args ...string) (int, string, string) {
	GinkgoHelper()
	root, err := Root(func(k string) string { return env[k] }, "v0.0.0")
	Expect(err).NotTo(HaveOccurred())
	var out, errOut bytes.Buffer
	code := cli.Run(root, args, strings.NewReader(""), &out, &errOut)
	return code, out.String(), errOut.String()
}

// failure decodes the JSON error cli writes on stderr.
func failure(stderr string) map[string]any {
	GinkgoHelper()
	var f map[string]any
	Expect(json.Unmarshal([]byte(strings.TrimSpace(stderr)), &f)).To(Succeed(), stderr)
	return f
}

var _ = Describe("thresh", Label(testsupport.Unit, testsupport.Req(29)), func() {
	BeforeEach(testsupport.ForbidNetwork)

	It("refuses a call without a token, before sending it, naming THRESH_TOKEN", Label(testsupport.Req(31)), func() {
		code, _, stderr := run(map[string]string{"THRESH_ENDPOINT": "http://thresh.invalid"}, "builds", "list", "--pipeline-slug", "hello")
		Expect(code).To(Equal(1))
		f := failure(stderr)
		Expect(f).To(HaveKeyWithValue("reason", "unauthenticated"))
		Expect(f).To(HaveKeyWithValue("code", "unauthenticated"))
		Expect(f["next_step"]).To(ContainSubstring("THRESH_TOKEN"))
	})

	It("refuses a call without an endpoint, naming THRESH_ENDPOINT", Label(testsupport.Req(31)), func() {
		code, _, stderr := run(map[string]string{"THRESH_TOKEN": "t"}, "build", "get", "--build-id", "b1")
		Expect(code).To(Equal(1))
		f := failure(stderr)
		Expect(f).To(HaveKeyWithValue("reason", "endpoint_unset"))
		Expect(f["next_step"]).To(ContainSubstring("THRESH_ENDPOINT"))
	})

	It("never echoes the configured token", func() {
		const secret = "tok-do-not-print"
		for _, args := range [][]string{{"--help"}, {"build", "submit", "--help"}, {"version"}} {
			_, out, errOut := run(map[string]string{"THRESH_TOKEN": secret}, args...)
			Expect(out+errOut).NotTo(ContainSubstring(secret), "%v", args)
		}
	})

	It("prints its version", func() {
		code, out, _ := run(nil, "version")
		Expect(code).To(Equal(0))
		Expect(out).To(Equal("v0.0.0\n"))
	})

	It("describes its MCP tools as one line of JSON, with the destructive annotation on terminate_environment", Label(testsupport.Req(32)), func() {
		code, out, _ := run(nil, "mcp", "--describe")
		Expect(code).To(Equal(0))
		Expect(strings.Count(out, "\n")).To(Equal(1))
		var d struct {
			Tools []struct {
				Name        string         `json:"name"`
				Annotations map[string]any `json:"annotations"`
			} `json:"tools"`
		}
		Expect(json.Unmarshal([]byte(out), &d)).To(Succeed())
		names := map[string]map[string]any{}
		for _, t := range d.Tools {
			names[t.Name] = t.Annotations
		}
		Expect(names).To(HaveKey("submit_build"))
		Expect(names["terminate_environment"]).To(HaveKeyWithValue("destructiveHint", true))
		Expect(names["get_build"]).To(HaveKeyWithValue("readOnlyHint", true))
	})

	It("takes exactly one MCP transport", func() {
		code, _, _ := run(nil, "mcp", "serve")
		Expect(code).To(Equal(2))
		code, _, _ = run(nil, "mcp", "serve", "--stdio", "--http", ":0")
		Expect(code).To(Equal(2))
	})

	Describe("token create", func() {
		It("takes the new token's fields as its own flags, leaving --token for the caller's", func() {
			code, _, stderr := run(map[string]string{"THRESH_ENDPOINT": "http://thresh.invalid"},
				"token", "create", "--description", "ci", "--scope", "read")
			Expect(code).To(Equal(1), "a valid request reaches the missing-token refusal")
			Expect(failure(stderr)).To(HaveKeyWithValue("reason", "unauthenticated"))
			Expect(failure(stderr)).To(HaveKey("request_id"), "the minted key is returned with the failure")
		})

		It("refuses a scope it doesn't know as a usage error", func() {
			code, _, _ := run(nil, "token", "create", "--description", "ci", "--scope", "admin")
			Expect(code).To(Equal(2))
		})
	})
})

// failingWriter fails every write, as a closed pipe does.
type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, errors.New("broken pipe") }

// fakeLogs serves scripted GetLog answers, WatchLog streams and GetJob
// answers.
type fakeLogs struct {
	mu      sync.Mutex
	gets    []*threshv1.GetLogResponse
	streams []*fakeStream
	// jobs answer GetJob in turn, the last one again once the rest are
	// used; with none, the job is running.
	jobs     []*threshv1.Job
	got      []int64
	watched  []string
	jobReads int
	// jobErr, when set, fails every GetJob.
	jobErr error
}

func (f *fakeLogs) GetJob(_ context.Context, req *threshv1.GetJobRequest) (*threshv1.GetJobResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.jobReads++
	if f.jobErr != nil {
		return nil, f.jobErr
	}
	if len(f.jobs) == 0 {
		return &threshv1.GetJobResponse{Job: &threshv1.Job{JobId: req.GetJobId(), State: threshv1.JobState_JOB_STATE_RUNNING, StartedAt: timestamppb.Now()}}, nil
	}
	j := f.jobs[0]
	if len(f.jobs) > 1 {
		f.jobs = f.jobs[1:]
	}
	return &threshv1.GetJobResponse{Job: j}, nil
}

func (f *fakeLogs) GetLog(_ context.Context, req *threshv1.GetLogRequest) (*threshv1.GetLogResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.got = append(f.got, req.GetOffset())
	if len(f.gets) == 0 {
		return nil, errors.New("no more reads")
	}
	r := f.gets[0]
	f.gets = f.gets[1:]
	return r, nil
}

func (f *fakeLogs) WatchLog(ctx context.Context, req *threshv1.WatchLogRequest) (logStream, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.watched = append(f.watched, req.GetAfter())
	if len(f.streams) == 0 {
		return &fakeStream{}, nil
	}
	st := f.streams[0]
	f.streams = f.streams[1:]
	st.ctx = ctx
	return st, nil
}

// fakeStream sends msgs, then fails with err, or blocks until its context
// ends when block is set, or ends.
type fakeStream struct {
	msgs     []*threshv1.WatchLogResponse
	err      error
	block    bool
	blocking chan struct{}
	ctx      context.Context
}

func (s *fakeStream) Receive() (*threshv1.WatchLogResponse, error) {
	if len(s.msgs) > 0 {
		m := s.msgs[0]
		s.msgs = s.msgs[1:]
		return m, nil
	}
	if s.err != nil {
		return nil, s.err
	}
	if s.block {
		close(s.blocking)
		<-s.ctx.Done()
		return nil, s.ctx.Err()
	}
	return nil, io.EOF
}

func (s *fakeStream) Close() error { return nil }

var _ = Describe("log watch", Label(testsupport.Unit, testsupport.Req(29)), func() {
	BeforeEach(testsupport.ForbidNetwork)

	var waits []int
	BeforeEach(func() { waits = nil })

	watch := func(ctx context.Context, logs *fakeLogs, args ...string) (int, string, string) {
		GinkgoHelper()
		cmd := logWatchWith(func() logReader { return logs }, func(_ context.Context, idle int) error {
			waits = append(waits, idle)
			return nil
		})
		var out, errOut bytes.Buffer
		code := cli.Run(cmd, append([]string{"job-1"}, args...), strings.NewReader(""), &out, &errOut, cli.WithContext(ctx))
		return code, out.String(), errOut.String()
	}

	// written reads the log so far, follows one stream, then reads the
	// rest of the ended log.
	written := func() *fakeLogs {
		return &fakeLogs{
			gets: []*threshv1.GetLogResponse{
				{Content: []byte("one\n"), NextOffset: 4, Cursor: "c1"},
				{Content: []byte("three\n"), NextOffset: 14, Cursor: "c3", Complete: true},
			},
			streams: []*fakeStream{{msgs: []*threshv1.WatchLogResponse{
				{Cursor: "c2"},
				{Cursor: "c2", Offset: 4, Content: []byte("two\n")},
			}}},
		}
	}

	It("writes the log's bytes in text mode, reading on from where each stream ended until the log is complete", func(ctx SpecContext) {
		logs := written()
		code, out, errOut := watch(ctx, logs, "-o", "text")
		Expect(code).To(Equal(0), errOut)
		Expect(out).To(Equal("one\ntwo\nthree\n"))
		Expect(logs.got).To(Equal([]int64{0, 8}))
		Expect(logs.watched).To(Equal([]string{"c1"}), "the stream follows from GetLog's cursor")
		Expect(waits).To(BeEmpty(), "a cycle that wrote bytes doesn't wait")
	})

	It("writes each piece as a JSON line at its own offset in JSON mode", func(ctx SpecContext) {
		code, out, errOut := watch(ctx, written(), "-o", "json")
		Expect(code).To(Equal(0), errOut)
		var offsets []float64
		for line := range strings.SplitSeq(strings.TrimSpace(out), "\n") {
			var m map[string]any
			Expect(json.Unmarshal([]byte(line), &m)).To(Succeed())
			offset, _ := m["offset"].(float64)
			offsets = append(offsets, offset)
		}
		Expect(offsets).To(Equal([]float64{0, 4, 8}))
	})

	It("starts from --offset", func(ctx SpecContext) {
		logs := &fakeLogs{gets: []*threshv1.GetLogResponse{{Content: []byte("rest\n"), NextOffset: 105, Complete: true}}}
		code, out, errOut := watch(ctx, logs, "--offset", "100", "-o", "text")
		Expect(code).To(Equal(0), errOut)
		Expect(out).To(Equal("rest\n"))
		Expect(logs.got).To(Equal([]int64{100}))
		code, _, _ = watch(ctx, logs, "--offset", "-1")
		Expect(code).To(Equal(cli.ExitUsage))
	})

	It("reports a gap on stderr and writes the bytes around it at their own offsets", func(ctx SpecContext) {
		gapped := func() *fakeLogs {
			return &fakeLogs{gets: []*threshv1.GetLogResponse{{
				Content: []byte("abXY"), NextOffset: 7, Complete: true,
				Gaps: []*threshv1.LogGap{{Offset: 2, Size: 3}},
			}}}
		}
		code, out, errOut := watch(ctx, gapped(), "-o", "text")
		Expect(code).To(Equal(0))
		Expect(out).To(Equal("abXY"))
		Expect(errOut).To(ContainSubstring("no bytes 2 to 4"))
		_, out, _ = watch(ctx, gapped(), "-o", "json")
		Expect(out).To(Equal(`{"content":"YWI="}`+"\n"+`{"offset":5,"content":"WFk="}`+"\n"), "offset 0 is omitted, as protobuf JSON omits zero values")
	})

	It("reports on stderr the state of a job that hasn't started, once per state, until bytes arrive", func(ctx SpecContext) {
		heartbeat := &threshv1.WatchLogResponse{Cursor: "c0"}
		logs := &fakeLogs{
			gets: []*threshv1.GetLogResponse{
				{NextOffset: 0, Cursor: "c0"},
				{NextOffset: 6, Complete: true},
			},
			streams: []*fakeStream{{msgs: []*threshv1.WatchLogResponse{
				heartbeat, heartbeat, heartbeat,
				{Cursor: "c1", Offset: 0, Content: []byte("hello\n")},
				{Cursor: "c1"},
			}}},
			jobs: []*threshv1.Job{
				{State: threshv1.JobState_JOB_STATE_RUNNABLE, WaitReason: "waiting for capacity"},
				{State: threshv1.JobState_JOB_STATE_PROVISIONING},
			},
		}
		code, out, errOut := watch(ctx, logs, "-o", "text")
		Expect(code).To(Equal(0), errOut)
		Expect(out).To(Equal("hello\n"))
		Expect(errOut).To(Equal(
			"thresh: job job-1 is runnable (waiting for capacity); waiting for it to start\n" +
				"thresh: job job-1 is provisioning; waiting for it to start\n"))
		Expect(logs.jobReads).To(Equal(4), "the job is read before the stream and at each heartbeat until bytes arrive")
	})

	It("stops reading the job once GetJob is refused as PermissionDenied or NotFound, and not on other failures", func(ctx SpecContext) {
		for code, reads := range map[connect.Code]int{
			connect.CodePermissionDenied: 1,
			connect.CodeNotFound:         1,
			connect.CodeUnavailable:      2,
		} {
			logs := &fakeLogs{
				gets: []*threshv1.GetLogResponse{
					{NextOffset: 0, Cursor: "c0"},
					{NextOffset: 0, Cursor: "c0"},
					{NextOffset: 0, Complete: true},
				},
				jobErr: connect.NewError(code, "no"),
			}
			exit, _, errOut := watch(ctx, logs, "-o", "text")
			Expect(exit).To(Equal(0), errOut)
			Expect(errOut).To(BeEmpty())
			Expect(logs.jobReads).To(Equal(reads), "%v", code)
		}
	})

	It("stops reading the job once it has started", func(ctx SpecContext) {
		logs := &fakeLogs{gets: []*threshv1.GetLogResponse{
			{NextOffset: 0, Cursor: "c0"},
			{NextOffset: 0, Cursor: "c0"},
			{NextOffset: 0, Complete: true},
		}}
		code, _, errOut := watch(ctx, logs, "-o", "text")
		Expect(code).To(Equal(0), errOut)
		Expect(errOut).To(BeEmpty())
		Expect(logs.jobReads).To(Equal(1))
	})

	It("waits longer before each cycle in a row that writes nothing", func(ctx SpecContext) {
		logs := &fakeLogs{gets: []*threshv1.GetLogResponse{
			{NextOffset: 0, Cursor: "c0"},
			{NextOffset: 0, Cursor: "c0"},
			{Content: []byte("x"), NextOffset: 1, Cursor: "c1"},
			{NextOffset: 1, Cursor: "c1"},
			{NextOffset: 1, Complete: true},
		}}
		code, out, errOut := watch(ctx, logs, "-o", "text")
		Expect(code).To(Equal(0), errOut)
		Expect(out).To(Equal("x"))
		Expect(waits).To(Equal([]int{1, 2, 1}), "the count resets once a cycle writes")
	})

	It("resumes a stream that breaks off from the byte it reached, with nothing missed or repeated", Label(testsupport.Req(33)), func(ctx SpecContext) {
		logs := &fakeLogs{
			gets: []*threshv1.GetLogResponse{
				{NextOffset: 0, Cursor: "c0"},
				{Content: []byte("rest\n"), NextOffset: 13, Complete: true},
			},
			streams: []*fakeStream{{
				msgs: []*threshv1.WatchLogResponse{{Cursor: "c1", Offset: 0, Content: []byte("partial\n")}},
				err:  connect.NewError(connect.CodeInternal, "protocol error: incomplete envelope: unexpected EOF"),
			}},
		}
		code, out, errOut := watch(ctx, logs, "-o", "text")
		Expect(code).To(Equal(0), errOut)
		Expect(out).To(Equal("partial\nrest\n"))
		Expect(logs.got).To(Equal([]int64{0, 8}), "the next cycle reads on from the byte the stream reached")
		Expect(errOut).To(ContainSubstring("broke off at byte 8"))
	})

	It("fails at once when a call is refused, having written what it received", func(ctx SpecContext) {
		logs := &fakeLogs{
			gets: []*threshv1.GetLogResponse{{NextOffset: 0, Cursor: "c0"}},
			streams: []*fakeStream{{
				msgs: []*threshv1.WatchLogResponse{{Offset: 0, Content: []byte("partial\n")}},
				err:  connect.NewError(connect.CodePermissionDenied, "read scope needed"),
			}},
		}
		code, out, _ := watch(ctx, logs, "-o", "text")
		Expect(code).To(Equal(1))
		Expect(out).To(Equal("partial\n"))
		Expect(logs.got).To(HaveLen(1), "a refusal isn't retried")
	})

	It("fails after 5 breaks in a row with nothing written between them", func(ctx SpecContext) {
		var gets []*threshv1.GetLogResponse
		var streams []*fakeStream
		for range maxBreaks {
			gets = append(gets, &threshv1.GetLogResponse{NextOffset: 0, Cursor: "c0"})
			streams = append(streams, &fakeStream{err: connect.NewError(connect.CodeUnavailable, "connection reset")})
		}
		logs := &fakeLogs{gets: gets, streams: streams}
		code, _, errOut := watch(ctx, logs, "-o", "text")
		Expect(code).To(Equal(1))
		Expect(logs.got).To(HaveLen(maxBreaks))
		Expect(strings.Count(errOut, "resuming")).To(Equal(maxBreaks - 1))
		Expect(waits).To(Equal([]int{1, 2, 3, 4}), "each break that wrote nothing waits longer")
	})

	It("counts breaks only since bytes were last written", func(ctx SpecContext) {
		broke := func() *fakeStream {
			return &fakeStream{err: connect.NewError(connect.CodeUnavailable, "connection reset")}
		}
		var gets []*threshv1.GetLogResponse
		var streams []*fakeStream
		for range maxBreaks - 1 {
			gets = append(gets, &threshv1.GetLogResponse{NextOffset: 0, Cursor: "c0"})
			streams = append(streams, broke())
		}
		gets = append(gets, &threshv1.GetLogResponse{Content: []byte("x"), NextOffset: 1, Cursor: "c1"})
		streams = append(streams, broke())
		for range maxBreaks - 2 {
			gets = append(gets, &threshv1.GetLogResponse{NextOffset: 1, Cursor: "c1"})
			streams = append(streams, broke())
		}
		gets = append(gets, &threshv1.GetLogResponse{NextOffset: 1, Complete: true})
		logs := &fakeLogs{gets: gets, streams: streams}
		code, out, errOut := watch(ctx, logs, "-o", "text")
		Expect(code).To(Equal(0), errOut)
		Expect(out).To(Equal("x"))
		Expect(strings.Count(errOut, "resuming")).To(Equal(2*maxBreaks - 2))
	})

	It("fails at once when it can't write the log out, without reading again", func(ctx SpecContext) {
		logs := written()
		cmd := logWatchWith(func() logReader { return logs }, func(context.Context, int) error { return nil })
		var errOut bytes.Buffer
		code := cli.Run(cmd, []string{"job-1", "-o", "text"}, strings.NewReader(""), failingWriter{}, &errOut, cli.WithContext(ctx))
		Expect(code).To(Equal(1))
		Expect(logs.got).To(HaveLen(1), "a failed write isn't a break to resume")
		Expect(errOut.String()).NotTo(ContainSubstring("resuming"))
	})

	It("stops with status 0 on an interrupt", func(ctx SpecContext) {
		// SIGINT would interrupt the suite too.
		was := interrupts
		interrupts = []os.Signal{syscall.SIGUSR2}
		DeferCleanup(func() { interrupts = was })
		st := &fakeStream{block: true, blocking: make(chan struct{})}
		logs := &fakeLogs{gets: []*threshv1.GetLogResponse{{NextOffset: 0, Cursor: "c0"}}, streams: []*fakeStream{st}}
		go func() {
			defer GinkgoRecover()
			<-st.blocking
			Expect(syscall.Kill(os.Getpid(), syscall.SIGUSR2)).To(Succeed())
		}()
		code, _, errOut := watch(ctx, logs, "-o", "text")
		Expect(code).To(Equal(0), errOut)
	}, SpecTimeout(10*time.Second))
})

var _ = Describe("thresh mcp serve --http", Label(testsupport.Unit, testsupport.Req(29)), func() {
	var (
		url  string
		seen []string
		mu   sync.Mutex
		stop func()
	)

	BeforeEach(func(ctx SpecContext) {
		seen = nil
		api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			seen = append(seen, r.Header.Get("Authorization"))
			mu.Unlock()
			switch {
			case strings.HasSuffix(r.URL.Path, "/thresh.v1.LogService/WatchLog"):
				// A stream that ends at once, with nothing sent: only the
				// end-of-stream envelope, which is JSON in every codec.
				w.Header().Set("Content-Type", "application/connect+proto")
				_, _ = w.Write([]byte{2, 0, 0, 0, 2, '{', '}'})
			case strings.HasSuffix(r.URL.Path, "/thresh.v1.JobService/GetJob"):
				b, _ := proto.Marshal(&threshv1.GetJobResponse{Job: &threshv1.Job{JobId: "j1", State: threshv1.JobState_JOB_STATE_PROVISIONING}})
				w.Header().Set("Content-Type", "application/proto")
				_, _ = w.Write(b)
			default:
				http.Error(w, "no", http.StatusServiceUnavailable)
			}
		}))
		DeferCleanup(api.Close)
		env := map[string]string{"THRESH_ENDPOINT": api.URL, "THRESH_TOKEN": "configured"}
		conn := &Connection{env: func(k string) string { return env[k] }}
		l, err := net.Listen("tcp", "127.0.0.1:0")
		Expect(err).NotTo(HaveOccurred())
		url = "http://" + l.Addr().String()
		sctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
		done := make(chan error, 1)
		go func() { done <- ServeHTTP(sctx, l, conn, "v0.0.0") }()
		stop = func() {
			cancel()
			http.DefaultClient.CloseIdleConnections()
			Eventually(done).WithTimeout(10 * time.Second).Should(Receive(BeNil()))
		}
		DeferCleanup(func() { stop() })
	})

	It("answers 401 to a request without a well-formed bearer token", func(ctx SpecContext) {
		for _, authorization := range []string{"", "Basic dTpw", "Bearer", "Bearer ", "Bearer a b"} {
			r, err := http.NewRequestWithContext(ctx, http.MethodPost, url, strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`))
			Expect(err).NotTo(HaveOccurred())
			r.Header.Set("Content-Type", "application/json")
			if authorization != "" {
				r.Header.Set("Authorization", authorization)
			}
			res, err := http.DefaultClient.Do(r)
			Expect(err).NotTo(HaveOccurred())
			_ = res.Body.Close()
			Expect(res.StatusCode).To(Equal(http.StatusUnauthorized), "Authorization: %q", authorization)
			Expect(res.Header.Get("WWW-Authenticate")).To(Equal("Bearer"))
		}
	})

	It("calls the API with each caller's own token, never the configured one", func(ctx SpecContext) {
		hc := &http.Client{Transport: bearerTransport{"caller-token"}}
		c := mcp.NewClient(&mcp.Implementation{Name: "spec", Version: "v0"}, nil)
		s, err := c.Connect(ctx, &mcp.StreamableClientTransport{Endpoint: url, HTTPClient: hc, MaxRetries: -1}, nil)
		Expect(err).NotTo(HaveOccurred())
		defer func() { _ = s.Close() }()
		tools, err := s.ListTools(ctx, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(tools.Tools).NotTo(BeEmpty())
		res, err := s.CallTool(ctx, &mcp.CallToolParams{Name: "get_build", Arguments: map[string]any{"build_id": "b1"}})
		Expect(err).NotTo(HaveOccurred())
		Expect(res.IsError).To(BeTrue(), "the fake API refuses every call")
		mu.Lock()
		defer mu.Unlock()
		Expect(seen).To(ConsistOf("Bearer caller-token"))
	})

	It("reads the job for watch_log's waiting with the caller's token too", func(ctx SpecContext) {
		hc := &http.Client{Transport: bearerTransport{"caller-token"}}
		c := mcp.NewClient(&mcp.Implementation{Name: "spec", Version: "v0"}, nil)
		s, err := c.Connect(ctx, &mcp.StreamableClientTransport{Endpoint: url, HTTPClient: hc, MaxRetries: -1}, nil)
		Expect(err).NotTo(HaveOccurred())
		defer func() { _ = s.Close() }()
		res, err := s.CallTool(ctx, &mcp.CallToolParams{Name: "watch_log", Arguments: map[string]any{"job_id": "j1"}})
		Expect(err).NotTo(HaveOccurred())
		Expect(res.IsError).To(BeFalse(), "%s", res.Content[0].(*mcp.TextContent).Text)
		Expect(res.StructuredContent).To(HaveKeyWithValue("waiting", ContainSubstring("job j1 is provisioning and hasn't started")))
		mu.Lock()
		defer mu.Unlock()
		Expect(seen).To(Equal([]string{"Bearer caller-token", "Bearer caller-token"}), "WatchLog, then GetJob")
	})
})

// bearerTransport sends every request with a bearer token.
type bearerTransport struct{ token string }

func (t bearerTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", "Bearer "+t.token)
	return http.DefaultTransport.RoundTrip(r)
}

// recordTransport records each request's path and answers nothing.
type recordTransport struct{ paths *[]string }

func (t recordTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	*t.paths = append(*t.paths, r.URL.Path)
	return nil, errors.New("recorded")
}

var _ = Describe("the API connection", Label(testsupport.Unit, testsupport.Req(29)), func() {
	BeforeEach(testsupport.ForbidNetwork)

	It("refuses a call over MCP HTTP that carries no caller's token, never using the configured one", Label(testsupport.Req(31)), func(ctx SpecContext) {
		env := map[string]string{"THRESH_ENDPOINT": "http://thresh.invalid", "THRESH_TOKEN": "configured"}
		conn := &Connection{env: func(k string) string { return env[k] }, callerToken: true}
		_, err := threshv1connect.NewBuildServiceClient(conn.Client()).GetBuild(ctx, &threshv1.GetBuildRequest{BuildId: "b1"})
		r, ok := rpcerror.Reason(err)
		Expect(ok).To(BeTrue(), "%v", err)
		Expect(r).To(Equal("unauthenticated"))
		Expect(err.Error()).To(ContainSubstring("Authorization: Bearer"))
	})

	It("sends streaming procedures under the endpoint's /stream path, and every other one unchanged", func() {
		var paths []string
		rt := streamRouter{next: recordTransport{&paths}, streaming: streamingProcedures()}
		for _, p := range []string{
			"/base/thresh.v1.LogService/WatchLog",
			"/base/thresh.v1.EventService/WatchEvents",
			"/base/thresh.v1.LogService/GetLog",
			"/thresh.v1.LogService/WatchLog",
		} {
			r, err := http.NewRequest(http.MethodPost, "https://thresh.invalid"+p, nil)
			Expect(err).NotTo(HaveOccurred())
			_, _ = rt.RoundTrip(r)
		}
		Expect(paths).To(Equal([]string{
			"/base/stream/thresh.v1.LogService/WatchLog",
			"/base/stream/thresh.v1.EventService/WatchEvents",
			"/base/thresh.v1.LogService/GetLog",
			"/stream/thresh.v1.LogService/WatchLog",
		}))
	})
})

var _ = Describe("thresh's token file", Label(testsupport.Unit, testsupport.Req(29), testsupport.Req(31)), func() {
	var (
		api  *httptest.Server
		mu   sync.Mutex
		seen []string
	)
	BeforeEach(func() {
		seen = nil
		api = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			seen = append(seen, r.Header.Get("Authorization"))
			mu.Unlock()
			http.Error(w, "no", http.StatusServiceUnavailable)
		}))
		DeferCleanup(api.Close)
	})
	authorizations := func() []string {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(seen)
	}
	tokenFile := func(content string) string {
		path := filepath.Join(GinkgoT().TempDir(), "token")
		Expect(os.WriteFile(path, []byte(content), 0o600)).To(Succeed())
		return path
	}

	It("sends the token in the file THRESH_TOKEN_FILE names, without the whitespace around it", func() {
		run(map[string]string{"THRESH_ENDPOINT": api.URL, "THRESH_TOKEN_FILE": tokenFile("from-file\n")}, "build", "get", "--build-id", "b1")
		Expect(authorizations()).To(ConsistOf("Bearer from-file"))
	})

	It("takes the file from --token-file too", func() {
		run(map[string]string{"THRESH_ENDPOINT": api.URL}, "--token-file", tokenFile("flag-file"), "build", "get", "--build-id", "b1")
		Expect(authorizations()).To(ConsistOf("Bearer flag-file"))
	})

	It("prefers THRESH_TOKEN to the file", func() {
		run(map[string]string{"THRESH_ENDPOINT": api.URL, "THRESH_TOKEN": "from-env", "THRESH_TOKEN_FILE": tokenFile("from-file")}, "build", "get", "--build-id", "b1")
		Expect(authorizations()).To(ConsistOf("Bearer from-env"))
	})

	It("doesn't read the file when each caller brings its own token", func(ctx SpecContext) {
		env := map[string]string{"THRESH_ENDPOINT": api.URL, "THRESH_TOKEN_FILE": filepath.Join(GinkgoT().TempDir(), "missing")}
		conn := &Connection{env: func(k string) string { return env[k] }, callerToken: true}
		builds := threshv1connect.NewBuildServiceClient(conn.Client())
		_, err := builds.GetBuild(WithBearer(ctx, "caller-token"), &threshv1.GetBuildRequest{BuildId: "b1"})
		Expect(err).To(HaveOccurred(), "the fake API refuses every call")
		Expect(authorizations()).To(ConsistOf("Bearer caller-token"))
	})

	It("refuses a call, before sending it, when the file is empty or can't be read", func() {
		code, _, stderr := run(map[string]string{"THRESH_ENDPOINT": api.URL, "THRESH_TOKEN_FILE": tokenFile(" \n")}, "build", "get", "--build-id", "b1")
		Expect(code).To(Equal(1))
		Expect(failure(stderr)).To(HaveKeyWithValue("reason", "unauthenticated"))
		code, _, stderr = run(map[string]string{"THRESH_ENDPOINT": api.URL, "THRESH_TOKEN_FILE": filepath.Join(GinkgoT().TempDir(), "missing")}, "build", "get", "--build-id", "b1")
		Expect(code).To(Equal(1))
		Expect(failure(stderr)).To(HaveKeyWithValue("reason", "config_invalid"))
		Expect(stderr).To(ContainSubstring("THRESH_TOKEN_FILE"))
		Expect(authorizations()).To(BeEmpty())
	})
})
