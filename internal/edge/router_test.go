package edge_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"

	"github.com/aws/aws-lambda-go/events"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/lambdahttp"
	"github.com/steading-ai/workshop/log"

	"github.com/steading-ai/thresh/internal/creds"
	"github.com/steading-ai/thresh/internal/creds/apitoken"
	"github.com/steading-ai/thresh/internal/creds/apitoken/apitokentest"
	"github.com/steading-ai/thresh/internal/creds/credstest"
	"github.com/steading-ai/thresh/internal/creds/keys"
	"github.com/steading-ai/thresh/internal/edge"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// harness is a router with the operations the specs exercise registered,
// each recording what reached it.
type harness struct {
	router *edge.Router
	svc    *creds.Service
	logs   *bytes.Buffer
	calls  []call
}

type call struct {
	Op        string
	Principal edge.Principal
	JobID     string
	Body      string
	Query     map[string][]string
	Forwarded string
	Cookie    string
}

func newHarness(maxBody int64) *harness {
	GinkgoHelper()
	local, err := keys.OpenLocal(filepath.Join(GinkgoT().TempDir(), "signing.pem"))
	Expect(err).NotTo(HaveOccurred())
	h := &harness{
		svc:  &creds.Service{Records: credstest.NewRecords(), Keys: local, SigningKey: local.ID()},
		logs: &bytes.Buffer{},
	}
	h.router = edge.New(edge.Options{
		Credentials: h.svc,
		MaxBody:     maxBody,
		Log:         log.Open(log.Options{Writer: h.logs, Format: log.JSON}),
	})
	record := func(op string) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			p, _ := edge.PrincipalOf(r)
			body, err := io.ReadAll(r.Body)
			Expect(err).NotTo(HaveOccurred())
			h.calls = append(h.calls, call{Op: op, Principal: p, JobID: r.PathValue("job_id"), Body: string(body), Query: r.URL.Query(), Forwarded: r.Header.Get("X-Forwarded-For"), Cookie: r.Header.Get("Cookie")})
			w.Header().Set("Content-Type", "application/json")
			out, _ := json.Marshal(map[string]any{"op": op, "query": r.URL.Query(), "forwarded": r.Header.Get("X-Forwarded-For"), "cookie": r.Header.Get("Cookie")})
			_, _ = w.Write(out)
		})
	}
	h.router.Register("agent.connect", http.MethodPost, "/connect", []edge.CredKind{edge.AgentAccessToken}, record("agent.connect"))
	h.router.Register("agent.register", http.MethodPost, "/register", []edge.CredKind{edge.RegistrationToken}, record("agent.register"))
	h.router.Register("agent.stop", http.MethodPost, "/stop", []edge.CredKind{edge.AgentAccessToken, edge.JobAccessToken}, record("agent.stop"))
	h.router.Register("job.start", http.MethodPut, "/jobs/{job_id}/start", []edge.CredKind{edge.JobAccessToken}, record("job.start"))
	h.router.Register("job.finish", http.MethodPut, "/jobs/{job_id}/finish", []edge.CredKind{edge.JobAccessToken}, record("job.finish"))
	h.router.Register("logs.chunk.upload", http.MethodPost, "/jobs/{job_id}/chunks", []edge.CredKind{edge.JobAccessToken}, record("logs.chunk.upload"))
	return h
}

func (h *harness) do(method, target, token string, body io.Reader, header ...string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, target, body)
	if token != "" {
		req.Header.Set("Authorization", "Token "+token)
	}
	for i := 0; i+1 < len(header); i += 2 {
		req.Header.Set(header[i], header[i+1])
	}
	rec := httptest.NewRecorder()
	h.router.ServeHTTP(rec, req)
	return rec
}

func message(rec *httptest.ResponseRecorder) string {
	GinkgoHelper()
	Expect(rec.Header().Get("Content-Type")).To(Equal("application/json"))
	var m struct {
		Message string `json:"message"`
	}
	Expect(json.Unmarshal(rec.Body.Bytes(), &m)).To(Succeed(), rec.Body.String())
	return m.Message
}

var _ = Describe("The edge router", Label(testsupport.Unit), func() {
	var (
		h        *harness
		ctx      context.Context
		jobToken string
		agent    string
	)

	BeforeEach(func() {
		testsupport.ForbidNetwork()
		ctx = context.Background()
		h = newHarness(1 << 10)
		var err error
		jobToken, err = h.svc.IssueJob(ctx, "env-1", "job.1")
		Expect(err).NotTo(HaveOccurred())
		agent, err = h.svc.IssueAgent(ctx, "env-1")
		Expect(err).NotTo(HaveOccurred())
	})

	It("refuses a job token on a route that takes only agent tokens, without calling the handler", Label(testsupport.Req(24), testsupport.Op("agent.connect")), func() {
		rec := h.do(http.MethodPost, "/v3/connect", jobToken, nil)
		Expect(rec.Code).To(Equal(http.StatusUnauthorized))
		Expect(message(rec)).NotTo(BeEmpty())
		Expect(h.calls).To(BeEmpty())

		rec = h.do(http.MethodPost, "/v3/connect", agent, nil)
		Expect(rec.Code).To(Equal(http.StatusOK))
		Expect(h.calls).To(ConsistOf(HaveField("Principal", edge.Principal{Kind: edge.AgentAccessToken, EnvID: "env-1"})))
	})

	It("takes either kind a route lists", Label(testsupport.Req(24), testsupport.Op("agent.stop")), func() {
		Expect(h.do(http.MethodPost, "/v3/stop", agent, nil).Code).To(Equal(http.StatusOK))
		Expect(h.do(http.MethodPost, "/v3/stop", jobToken, nil).Code).To(Equal(http.StatusOK))
	})

	It("refuses an unknown, revoked or malformed token, and never echoes or logs it", Label(testsupport.Req(24), testsupport.Req(27), testsupport.Op("job.start"), testsupport.Op("agent.register")), func() {
		revoked, err := h.svc.IssueJob(ctx, "env-2", "job.2")
		Expect(err).NotTo(HaveOccurred())
		Expect(h.svc.RevokeAgentToken(ctx, "env-2")).To(Succeed())
		unknown := creds.PrefixJob + strings.Repeat("Q", 43)
		for _, token := range []string{unknown, revoked, creds.PrefixJob + "short", "bkjat_x.y.z", "not-a-token"} {
			for _, target := range []string{"/v3/jobs/job.2/start", "/v3/register"} {
				method := http.MethodPost
				if target == "/v3/jobs/job.2/start" {
					method = http.MethodPut
				}
				rec := h.do(method, target, token, nil)
				Expect(rec.Code).To(Equal(http.StatusUnauthorized), token)
				Expect(message(rec)).NotTo(BeEmpty())
				Expect(rec.Body.String()).NotTo(ContainSubstring(token))
			}
		}
		Expect(h.calls).To(BeEmpty())
		Expect(h.logs.String()).NotTo(BeEmpty())
		for _, token := range []string{unknown, revoked} {
			Expect(h.logs.String()).NotTo(ContainSubstring(token))
			Expect(h.logs.String()).NotTo(ContainSubstring(creds.Hash(token)))
		}
	})

	It("refuses a native API token, even one whose credential exists, without calling the handler", Label(testsupport.Req(24), testsupport.Req(31), testsupport.Op("agent.register"), testsupport.Op("job.start")), func() {
		tokens := &apitoken.Service{Store: &apitokentest.Memory{}, NewID: func() string { return "tok" }}
		_, operate, err := tokens.Issue(ctx, apitoken.Token{Description: "d", Scope: apitoken.Operate}, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(h.svc.Records.Create(ctx, creds.Record{Hash: creds.Hash(operate), Kind: apitoken.Kind})).To(Succeed())
		for _, scheme := range []string{"Token", "Bearer"} {
			Expect(h.do(http.MethodPost, "/v3/register", "", nil, "Authorization", scheme+" "+operate).Code).To(Equal(http.StatusUnauthorized))
			Expect(h.do(http.MethodPut, "/v3/jobs/job.1/start", "", nil, "Authorization", scheme+" "+operate).Code).To(Equal(http.StatusUnauthorized))
		}
		Expect(h.calls).To(BeEmpty())
	})

	It("refuses a request with no Authorization header, or another scheme", Label(testsupport.Req(24), testsupport.Op("job.start")), func() {
		Expect(h.do(http.MethodPut, "/v3/jobs/job.1/start", "", nil).Code).To(Equal(http.StatusUnauthorized))
		Expect(h.do(http.MethodPut, "/v3/jobs/job.1/start", "", nil, "Authorization", "Basic "+jobToken).Code).To(Equal(http.StatusUnauthorized))
		Expect(h.do(http.MethodPut, "/v3/jobs/job.1/start", "", nil, "Authorization", "Bearer "+jobToken).Code).To(Equal(http.StatusOK))
	})

	It("admits a job token whose job has an outcome to finish alone", Label(testsupport.Req(24), testsupport.Op("job.finish"), testsupport.Op("job.start")), func() {
		Expect(h.svc.RevokeJobToken(ctx, "env-1", "job.1")).To(Succeed())
		Expect(h.do(http.MethodPut, "/v3/jobs/job.1/start", jobToken, nil).Code).To(Equal(http.StatusUnauthorized))
		rec := h.do(http.MethodPut, "/v3/jobs/job.1/finish", jobToken, nil)
		Expect(rec.Code).To(Equal(http.StatusOK))
		Expect(h.calls).To(ConsistOf(HaveField("Principal.FinishOnly", BeTrue())))
	})

	It("passes a path-escaped job ID to the handler unescaped", Label(testsupport.Op("job.start")), func() {
		Expect(h.do(http.MethodPut, "/v3/jobs/job%2E1/start", jobToken, nil).Code).To(Equal(http.StatusOK))
		Expect(h.do(http.MethodPut, "/v3/jobs/a%2Fb%2Ec/start", jobToken, nil).Code).To(Equal(http.StatusOK))
		Expect(h.calls).To(HaveLen(2))
		Expect(h.calls[0].JobID).To(Equal("job.1"))
		Expect(h.calls[1].JobID).To(Equal("a/b.c"))
	})

	It("answers an unknown route 404 with a JSON message", func() {
		rec := h.do(http.MethodGet, "/v3/nowhere", agent, nil)
		Expect(rec.Code).To(Equal(http.StatusNotFound))
		Expect(message(rec)).To(Equal("not found"))
		Expect(h.do(http.MethodGet, "/v4/connect", agent, nil).Code).To(Equal(http.StatusNotFound))
	})

	It("answers streaming pings with gRPC UNIMPLEMENTED, to an agent token only", Label(testsupport.Req(24), testsupport.Op("dispatch.stream_pings")), func() {
		rec := h.do(http.MethodPost, edge.StreamPingsPath, agent, nil, "Content-Type", "application/grpc")
		Expect(rec.Code).To(Equal(http.StatusOK))
		Expect(rec.Header().Get("Content-Type")).To(Equal("application/grpc"))
		Expect(rec.Header().Get("Grpc-Status")).To(Equal("12"))
		Expect(h.do(http.MethodPost, edge.StreamPingsPath, "", nil).Code).To(Equal(http.StatusUnauthorized))
		Expect(h.do(http.MethodPost, edge.StreamPingsPath, jobToken, nil).Code).To(Equal(http.StatusUnauthorized))
	})

	It("answers 404, never a redirect, for a path that isn't clean, with or without a credential", Label(testsupport.Op("job.start")), func() {
		for _, target := range []string{"/v3/jobs/../jobs/job.1/start", "/v3//jobs/job.1/start", "/v3/jobs/job.1/start/", "/v3/./jobs/job.1/start"} {
			for _, token := range []string{"", jobToken} {
				rec := h.do(http.MethodPut, target, token, nil)
				Expect(rec.Code).To(Equal(http.StatusNotFound), target)
				Expect(message(rec)).To(Equal("not found"))
			}
		}
		Expect(h.calls).To(BeEmpty())
	})

	It("answers 500 when the credential can't be checked, and logs neither the token nor its hash", Label(testsupport.Req(27), testsupport.Op("job.start")), func() {
		h.svc.Records = failing{h.svc.Records}
		rec := h.do(http.MethodPut, "/v3/jobs/job.1/start", jobToken, nil)
		Expect(rec.Code).To(Equal(http.StatusInternalServerError))
		Expect(message(rec)).To(Equal("internal error"))
		Expect(h.logs.String()).To(ContainSubstring("verifying a credential"))
		Expect(h.logs.String()).NotTo(ContainSubstring(jobToken))
		Expect(h.logs.String()).NotTo(ContainSubstring(creds.Hash(jobToken)))
	})

	Describe("a gzip body", Label(testsupport.Op("logs.chunk.upload")), func() {
		It("reaches the handler decoded", func() {
			var gz bytes.Buffer
			zw := gzip.NewWriter(&gz)
			_, _ = zw.Write([]byte("hello"))
			Expect(zw.Close()).To(Succeed())
			rec := h.do(http.MethodPost, "/v3/jobs/job.1/chunks?sequence=1", jobToken, &gz, "Content-Encoding", "gzip")
			Expect(rec.Code).To(Equal(http.StatusOK))
			Expect(h.calls).To(ConsistOf(HaveField("Body", "hello")))
		})

		It("is refused 413 past the cap, before it is read whole", func() {
			var gz bytes.Buffer
			zw := gzip.NewWriter(&gz)
			_, _ = zw.Write(bytes.Repeat([]byte("x"), 8<<20))
			Expect(zw.Close()).To(Succeed())
			total := gz.Len()
			src := &counting{r: &gz}
			rec := h.do(http.MethodPost, "/v3/jobs/job.1/chunks?sequence=1", jobToken, src, "Content-Encoding", "gzip")
			Expect(rec.Code).To(Equal(http.StatusRequestEntityTooLarge))
			Expect(message(rec)).NotTo(BeEmpty())
			Expect(src.n).To(BeNumerically("<", total))
			Expect(h.calls).To(BeEmpty())
		})

		It("is refused 413 by its declared length before any of it is read", func() {
			src := &counting{r: strings.NewReader(strings.Repeat("x", 2<<10))}
			req := httptest.NewRequest(http.MethodPost, "/v3/jobs/job.1/chunks?sequence=1", src)
			req.ContentLength = 2 << 10
			req.Header.Set("Authorization", "Token "+jobToken)
			rec := httptest.NewRecorder()
			h.router.ServeHTTP(rec, req)
			Expect(rec.Code).To(Equal(http.StatusRequestEntityTooLarge))
			Expect(src.n).To(BeZero())
		})

		It("is refused 415 in any other encoding", func() {
			for _, enc := range []string{"br", "deflate", "gzip, br"} {
				rec := h.do(http.MethodPost, "/v3/jobs/job.1/chunks?sequence=1", jobToken, strings.NewReader("x"), "Content-Encoding", enc)
				Expect(rec.Code).To(Equal(http.StatusUnsupportedMediaType), enc)
			}
			Expect(h.calls).To(BeEmpty())
		})

		It("is refused 400 when it isn't gzip", func() {
			rec := h.do(http.MethodPost, "/v3/jobs/job.1/chunks?sequence=1", jobToken, strings.NewReader("plain"), "Content-Encoding", "gzip")
			Expect(rec.Code).To(Equal(http.StatusBadRequest))
		})
	})

	It("answers a Lambda payload v2 event exactly as it answers the request directly", Label(testsupport.Op("job.start"), testsupport.Op("logs.chunk.upload"), testsupport.Op("agent.connect"), testsupport.Op("agent.stop"), testsupport.Op("dispatch.stream_pings")), func() {
		serve := lambdahttp.HTTPAPI(h.router)
		files, err := filepath.Glob("testdata/*.json")
		Expect(err).NotTo(HaveOccurred())
		Expect(files).To(HaveLen(6))
		for _, f := range files {
			raw, err := os.ReadFile(f)
			Expect(err).NotTo(HaveOccurred())
			raw = bytes.ReplaceAll(raw, []byte("{{JOB_TOKEN}}"), []byte(jobToken))
			raw = bytes.ReplaceAll(raw, []byte("{{AGENT_TOKEN}}"), []byte(agent))
			var e events.APIGatewayV2HTTPRequest
			Expect(json.Unmarshal(raw, &e)).To(Succeed())

			got, err := serve(ctx, e)
			Expect(err).NotTo(HaveOccurred())

			direct := directRequest(e)
			rec := httptest.NewRecorder()
			h.router.ServeHTTP(rec, direct)
			Expect(got.StatusCode).To(Equal(rec.Code), f)
			body := got.Body
			if got.IsBase64Encoded {
				Expect(rec.Header().Get("Content-Type")).To(Equal("application/grpc"), "only a binary type is sent base64: %s", f)
				decoded, err := base64Decode(got.Body)
				Expect(err).NotTo(HaveOccurred())
				body = string(decoded)
			}
			Expect(body).To(Equal(rec.Body.String()), f)
			want := map[string]string{}
			for k, v := range rec.Header() {
				want[k] = strings.Join(v, ",")
			}
			Expect(got.Headers).To(Equal(want), f)
			Expect(got.Cookies).To(BeEmpty(), f)
		}
		By("the query, the joined header and the cookies reached the handler as sent")
		var stop []call
		for _, c := range h.calls {
			if c.Op == "agent.stop" {
				stop = append(stop, c)
			}
		}
		Expect(stop).To(HaveLen(2))
		for _, c := range stop {
			Expect(c.Query).To(Equal(map[string][]string{"force": {"true"}, "reason": {"a b", "c"}}))
			Expect(c.Forwarded).To(Equal("198.51.100.7, 203.0.113.9"))
			Expect(c.Cookie).To(Equal("session=abc; theme=dark"))
		}
		By("the gzip chunk reached its handler decoded, both ways")
		var chunks []string
		for _, c := range h.calls {
			if c.Op == "logs.chunk.upload" {
				chunks = append(chunks, c.Body)
			}
		}
		Expect(chunks).To(Equal([]string{"hello from the job log\n", "hello from the job log\n"}))
	})

	It("answers no message that ends in a suffix the agent retries on", func() {
		// docs/specs/006-job-acquisition.md "Retry": the suffixes whose
		// presence makes an HTTP error retryable.
		suffixes := []string{
			"connection refused", "connection reset by peer", "connection timed out", "operation timed out",
			"no such host", "remote error: handshake failure", "unexpected EOF", "EOF", "http2: client connection lost",
		}
		for _, m := range edge.Messages {
			for _, s := range suffixes {
				Expect(strings.HasSuffix(m, s)).To(BeFalse(), "%q ends in %q", m, s)
			}
		}
	})

	It("refuses a registration with no credential kinds", func() {
		Expect(func() { h.router.Register("x.y", http.MethodGet, "/x", nil, http.NotFoundHandler()) }).To(Panic())
	})
})

// directRequest builds the request API Gateway would have sent the edge
// for e, to compare with what lambdahttp builds.
func directRequest(e events.APIGatewayV2HTTPRequest) *http.Request {
	GinkgoHelper()
	body := []byte(e.Body)
	if e.IsBase64Encoded {
		var err error
		body, err = base64Decode(e.Body)
		Expect(err).NotTo(HaveOccurred())
	}
	target := e.RawPath
	if e.RawQueryString != "" {
		target += "?" + e.RawQueryString
	}
	req := httptest.NewRequest(e.RequestContext.HTTP.Method, target, bytes.NewReader(body))
	for k, v := range e.Headers {
		req.Header.Set(k, v)
	}
	if len(e.Cookies) > 0 {
		req.Header.Set("Cookie", strings.Join(e.Cookies, "; "))
	}
	return req
}

// counting counts the bytes read through it.
type counting struct {
	r io.Reader
	n int
}

func (c *counting) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += n
	return n, err
}

func base64Decode(s string) ([]byte, error) { return base64.StdEncoding.DecodeString(s) }

// failing fails every read, as a store that can't be reached does.
type failing struct{ creds.Records }

func (failing) Get(context.Context, string) (creds.Record, error) {
	return creds.Record{}, errors.New("dynamodb: request failed")
}
