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
	"strings"
	"sync"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/spf13/cobra"
	"github.com/steading-ai/workshop/cli"

	threshv1 "github.com/steading-ai/thresh/gen/thresh/v1"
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

// fakeLogs serves scripted WatchLog streams and GetLog answers.
type fakeLogs struct {
	streams [][]*threshv1.WatchLogResponse
	gets    []*threshv1.GetLogResponse
	watched []*threshv1.WatchLogRequest
	got     []*threshv1.GetLogRequest
}

func (f *fakeLogs) WatchLog(_ context.Context, req *threshv1.WatchLogRequest) (logStream, error) {
	f.watched = append(f.watched, req)
	if len(f.streams) == 0 {
		return nil, errors.New("no more streams")
	}
	st := &fakeStream{msgs: f.streams[0]}
	f.streams = f.streams[1:]
	return st, nil
}

func (f *fakeLogs) GetLog(_ context.Context, req *threshv1.GetLogRequest) (*threshv1.GetLogResponse, error) {
	f.got = append(f.got, req)
	if len(f.gets) == 0 {
		return nil, errors.New("no more reads")
	}
	r := f.gets[0]
	f.gets = f.gets[1:]
	return r, nil
}

type fakeStream struct{ msgs []*threshv1.WatchLogResponse }

func (s *fakeStream) Receive() (*threshv1.WatchLogResponse, error) {
	if len(s.msgs) == 0 {
		return nil, io.EOF
	}
	m := s.msgs[0]
	s.msgs = s.msgs[1:]
	return m, nil
}

func (s *fakeStream) Close() error { return nil }

var _ = Describe("log watch", Label(testsupport.Unit, testsupport.Req(29)), func() {
	BeforeEach(testsupport.ForbidNetwork)

	// A first stream that ends at the API's maximum duration, then a
	// second that ends with the log.
	script := func() *fakeLogs {
		return &fakeLogs{
			streams: [][]*threshv1.WatchLogResponse{
				{{Cursor: "c1", Offset: 0, Content: []byte("one\n")}, {Cursor: "c2"}},
				{{Cursor: "c4", Offset: 8, Content: []byte("three\n")}},
			},
			gets: []*threshv1.GetLogResponse{
				{Content: []byte("two\n"), NextOffset: 8, Cursor: "c3"},
				{NextOffset: 14, Cursor: "c5", Complete: true},
			},
		}
	}

	follow := func(logs *fakeLogs, args ...string) (int, string, string) {
		GinkgoHelper()
		cmd := &cobra.Command{Use: "watch", RunE: func(cmd *cobra.Command, _ []string) error {
			return followLog(cmd.Context(), logs, cli.PrinterFrom(cmd), "job-1", "")
		}}
		var out, errOut bytes.Buffer
		code := cli.Run(cmd, args, strings.NewReader(""), &out, &errOut)
		return code, out.String(), errOut.String()
	}

	It("writes the log's bytes in text mode, resuming each stream from the last cursor until GetLog says the log is complete", func() {
		logs := script()
		code, out, errOut := follow(logs, "-o", "text")
		Expect(code).To(Equal(0), errOut)
		Expect(out).To(Equal("one\ntwo\nthree\n"))
		Expect(logs.watched).To(HaveLen(2))
		Expect(logs.watched[0].GetAfter()).To(BeEmpty())
		Expect(logs.watched[1].GetAfter()).To(Equal("c3"), "the second stream resumes after GetLog's bytes")
		Expect(logs.got[0].GetOffset()).To(Equal(int64(4)))
		Expect(logs.got[1].GetOffset()).To(Equal(int64(14)))
	})

	It("writes each message as a JSON line in JSON mode, GetLog's bytes included", func() {
		code, out, errOut := follow(script(), "-o", "json")
		Expect(code).To(Equal(0), errOut)
		lines := strings.Split(strings.TrimSpace(out), "\n")
		Expect(lines).To(HaveLen(4))
		var m map[string]any
		Expect(json.Unmarshal([]byte(lines[2]), &m)).To(Succeed())
		Expect(m).To(HaveKeyWithValue("cursor", "c3"))
		Expect(m).To(HaveKeyWithValue("offset", BeNumerically("==", 4)))
	})

	It("fails when a stream fails", func() {
		code, _, _ := follow(&fakeLogs{}, "-o", "text")
		Expect(code).To(Equal(1))
	})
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
			http.Error(w, "no", http.StatusServiceUnavailable)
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
			Eventually(done).Should(Receive(BeNil()))
		}
		DeferCleanup(func() { stop() })
	})

	It("answers 401 to a request without a bearer token", func(ctx SpecContext) {
		res, err := http.Post(url, "application/json", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`))
		Expect(err).NotTo(HaveOccurred())
		defer func() { _ = res.Body.Close() }()
		Expect(res.StatusCode).To(Equal(http.StatusUnauthorized))
		Expect(res.Header.Get("WWW-Authenticate")).To(Equal("Bearer"))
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
	It("sends streaming procedures under the endpoint's /stream path, and every other one unchanged", func() {
		var paths []string
		rt := streamRouter{next: recordTransport{&paths}, streaming: streamingProcedures()}
		for _, p := range []string{
			"/base/thresh.v1.LogService/WatchLog",
			"/base/thresh.v1.EventService/WatchEvents",
			"/base/thresh.v1.LogService/GetLog",
		} {
			r, err := http.NewRequest(http.MethodPost, "https://thresh.invalid"+p, nil)
			Expect(err).NotTo(HaveOccurred())
			_, _ = rt.RoundTrip(r)
		}
		Expect(paths).To(Equal([]string{
			"/base/stream/thresh.v1.LogService/WatchLog",
			"/base/stream/thresh.v1.EventService/WatchEvents",
			"/base/thresh.v1.LogService/GetLog",
		}))
	})
})
