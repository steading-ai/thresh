package lifecycle_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/log"

	"github.com/steading-ai/thresh/internal/creds"
	"github.com/steading-ai/thresh/internal/creds/credstest"
	"github.com/steading-ai/thresh/internal/creds/keys"
	"github.com/steading-ai/thresh/internal/domain/agent"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/edge"
	"github.com/steading-ai/thresh/internal/edge/lifecycle"
	"github.com/steading-ai/thresh/internal/testsupport"
)

const registerBody = `{"name":"thresh-%hostname","hostname":"ip-10-0-0-1","os":"linux","arch":"arm64","version":"4.15.0","build":"12345",` +
	`"meta_data":["queue=default"],"features":["acquire-job"],"ignore_in_dispatches":true}`

var _ = Describe("The agent lifecycle", Label(testsupport.Unit), func() {
	var (
		ctx    context.Context
		svc    *creds.Service
		store  *memStore
		router *edge.Router
		logs   *bytes.Buffer
	)

	do := func(method, path, token, body string) *httptest.ResponseRecorder {
		var r io.Reader
		if body != "" {
			r = strings.NewReader(body)
		}
		req := httptest.NewRequest(method, "/v3"+path, r)
		if token != "" {
			req.Header.Set("Authorization", "Token "+token)
		}
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		return rec
	}
	decode := func(rec *httptest.ResponseRecorder) map[string]any {
		GinkgoHelper()
		Expect(rec.Header().Get("Content-Type")).To(Equal("application/json"))
		var m map[string]any
		Expect(json.Unmarshal(rec.Body.Bytes(), &m)).To(Succeed(), rec.Body.String())
		return m
	}
	acquisition := func(envID, jobID string) string {
		GinkgoHelper()
		t, err := svc.IssueAcquisition(ctx, envID, jobID, time.Now().Add(time.Hour))
		Expect(err).NotTo(HaveOccurred())
		return t
	}
	register := func(token string) map[string]any {
		GinkgoHelper()
		rec := do(http.MethodPost, "/register", token, registerBody)
		Expect(rec.Code).To(Equal(http.StatusOK), rec.Body.String())
		return decode(rec)
	}

	BeforeEach(func() {
		testsupport.ForbidNetwork()
		ctx = context.Background()
		local, err := keys.OpenLocal(filepath.Join(GinkgoT().TempDir(), "signing.pem"))
		Expect(err).NotTo(HaveOccurred())
		svc = &creds.Service{Records: credstest.NewRecords(), Keys: local, SigningKey: local.ID()}
		store = newMemStore()
		store.seed("env-1", state.EnvBooting, "job-1")
		store.seed("env-2", state.EnvBooting, "job-2")
		logs = &bytes.Buffer{}
		router = edge.New(edge.Options{Credentials: svc, Log: log.Discard()})
		Expect(lifecycle.Register(router, lifecycle.Options{
			Agents:       &agent.Service{Store: store, Tokens: svc},
			Intervals:    lifecycle.Intervals{Ping: 10, Heartbeat: 60, JobStatus: 5},
			Organization: "acme",
			Log:          log.Open(log.Options{Writer: logs, Format: log.JSON}),
		})).To(Succeed())
	})

	Describe("register", Label(testsupport.Op("agent.register"), testsupport.Req(24)), func() {
		It("binds the environment and answers an agent token and positive intervals", func() {
			r := register(acquisition("env-1", "job-1"))
			Expect(r["access_token"]).To(HavePrefix("bkaa_"))
			Expect(r["id"]).To(MatchRegexp(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`))
			Expect(r["name"]).To(Equal("thresh-%hostname"))
			for _, k := range []string{"ping_interval", "heartbeat_interval", "job_status_interval"} {
				Expect(r[k]).To(BeNumerically(">", 0), k)
			}
			Expect(r).NotTo(HaveKey("endpoint"))
			Expect(r).NotTo(HaveKey("request_headers"))
			Expect(store.env("env-1").State).To(Equal(state.EnvBound))
			Expect(store.agents[r["id"].(string)].Features).To(ConsistOf("acquire-job"))
		})

		It("binds an environment whose agent registers before the provisioner records that the backend accepted it", func() {
			store.seed("env-3", state.EnvRequested, "job-3")
			register(acquisition("env-3", "job-3"))
			Expect(store.env("env-3").State).To(Equal(state.EnvBound))
		})

		It("answers a repeat before acquire with the same agent and a new token, revoking the old one", func() {
			token := acquisition("env-1", "job-1")
			first := register(token)
			version := store.env("env-1").Version
			second := register(token)
			Expect(second["id"]).To(Equal(first["id"]))
			Expect(second["access_token"]).NotTo(Equal(first["access_token"]))
			Expect(store.env("env-1").Version).To(Equal(version))
			Expect(do(http.MethodPost, "/heartbeat", first["access_token"].(string), `{}`).Code).To(Equal(http.StatusUnauthorized))
			Expect(do(http.MethodPost, "/heartbeat", second["access_token"].(string), `{}`).Code).To(Equal(http.StatusOK))
		})

		It("answers the exact not-eligible 422 for a canceled job, a draining environment, or another environment's job", func() {
			store.setJob("job-1", state.JobCanceled)
			store.seed("env-3", state.EnvDraining, "job-3")
			for _, token := range []string{acquisition("env-1", "job-1"), acquisition("env-3", "job-3"), acquisition("env-2", "job-1")} {
				rec := do(http.MethodPost, "/register", token, registerBody)
				Expect(rec.Code).To(Equal(http.StatusUnprocessableEntity))
				Expect(decode(rec)).To(HaveKeyWithValue("message", "Job is not eligible for job acquisition registration"))
			}
			Expect(store.env("env-1").State).To(Equal(state.EnvBooting))
			Expect(store.env("env-3").State).To(Equal(state.EnvDraining))
			Expect(store.env("env-3").AgentID).To(BeEmpty())
		})

		It("refuses an agent token, and an acquisition token spent by acquire, with 401", func() {
			token := acquisition("env-1", "job-1")
			agentToken := register(token)["access_token"].(string)
			Expect(do(http.MethodPost, "/register", agentToken, registerBody).Code).To(Equal(http.StatusUnauthorized))
			Expect(svc.SpendAcquisition(ctx, token)).To(Succeed())
			Expect(do(http.MethodPost, "/register", token, registerBody).Code).To(Equal(http.StatusUnauthorized))
		})

		It("refuses a body that isn't JSON with 400", func() {
			Expect(do(http.MethodPost, "/register", acquisition("env-1", "job-1"), "not json").Code).To(Equal(http.StatusBadRequest))
		})
	})

	Describe("with a registered agent", func() {
		var agentToken, agentID string

		BeforeEach(func() {
			r := register(acquisition("env-1", "job-1"))
			agentToken, agentID = r["access_token"].(string), r["id"].(string)
		})

		It("connects and disconnects, each twice, with 2xx", Label(testsupport.Op("agent.connect"), testsupport.Op("agent.disconnect"), testsupport.Req(8)), func() {
			for range 2 {
				Expect(do(http.MethodPost, "/connect", agentToken, "").Code).To(Equal(http.StatusOK))
			}
			Expect(store.connected[agentID]).To(BeTrue())
			for range 2 {
				Expect(do(http.MethodPost, "/disconnect", agentToken, "").Code).To(Equal(http.StatusOK))
			}
			Expect(store.connected[agentID]).To(BeFalse())
			Expect(store.env("env-1").State).To(Equal(state.EnvBound))
		})

		It("records a heartbeat on the token's own environment and answers JSON", Label(testsupport.Op("agent.heartbeat"), testsupport.Req(24)), func() {
			rec := do(http.MethodPost, "/heartbeat", agentToken, `{"sent_at":"2026-12-02T10:15:30.123456789+11:00"}`)
			Expect(rec.Code).To(Equal(http.StatusOK))
			body := decode(rec)
			Expect(body).To(HaveKeyWithValue("sent_at", "2026-12-02T10:15:30.123456789+11:00"))
			Expect(body).To(HaveKey("received_at"))
			Expect(store.heartbeats).To(HaveKey("env-1"))

			By("another environment's agent token reaches only its own environment")
			other := register(acquisition("env-2", "job-2"))["access_token"].(string)
			delete(store.heartbeats, "env-1")
			Expect(do(http.MethodPost, "/heartbeat", other, `{}`).Code).To(Equal(http.StatusOK))
			Expect(store.heartbeats).To(HaveKey("env-2"))
			Expect(store.heartbeats).NotTo(HaveKey("env-1"))
		})

		It("tells the agent to disconnect on ping, never with a job or pause, and drains the environment", Label(testsupport.Op("dispatch.ping"), testsupport.Req(1)), func() {
			for range 2 {
				rec := do(http.MethodGet, "/ping", agentToken, "")
				Expect(rec.Code).To(Equal(http.StatusOK))
				Expect(decode(rec)).To(Equal(map[string]any{"action": "disconnect"}))
			}
			Expect(store.env("env-1").State).To(Equal(state.EnvDraining))
		})

		It("drains the environment on stop from the agent or its job, and answers a repeat 2xx", Label(testsupport.Op("agent.stop"), testsupport.Req(8)), func() {
			job, err := svc.IssueJob(ctx, "env-1", "job-1")
			Expect(err).NotTo(HaveOccurred())
			Expect(do(http.MethodPost, "/stop", job, `{"force":true}`).Code).To(Equal(http.StatusOK))
			Expect(store.env("env-1").State).To(Equal(state.EnvDraining))
			Expect(do(http.MethodPost, "/stop", agentToken, `{}`).Code).To(Equal(http.StatusOK))
			Expect(store.env("env-1").State).To(Equal(state.EnvDraining))
		})

		It("accepts a job's pause and resume, with or without a note or timeout, and changes nothing", Label(testsupport.Op("agent.pause"), testsupport.Op("agent.resume"), testsupport.Req(25)), func() {
			job, err := svc.IssueJob(ctx, "env-1", "job-1")
			Expect(err).NotTo(HaveOccurred())
			before := store.env("env-1")
			for _, c := range []struct{ path, body string }{
				{"/pause", `{}`},
				{"/pause", `{"note":"maintenance","timeout_in_minutes":60}`},
				{"/resume", ""},
			} {
				rec := do(http.MethodPost, c.path, job, c.body)
				Expect(rec.Code).To(Equal(http.StatusOK), c.path)
				Expect(decode(rec)).To(BeEmpty(), c.path)
			}
			Expect(store.env("env-1")).To(Equal(before), "the environment is as it was")
			rec := do(http.MethodGet, "/ping", agentToken, "")
			Expect(decode(rec)).To(Equal(map[string]any{"action": "disconnect"}), "the agent is never told to pause")
		})

		It("refuses pause and resume with the agent's own token, which the agent never sends them with", Label(testsupport.Op("agent.pause"), testsupport.Op("agent.resume"), testsupport.Req(25)), func() {
			for _, path := range []string{"/pause", "/resume"} {
				Expect(do(http.MethodPost, path, agentToken, `{}`).Code).To(Equal(http.StatusUnauthorized), path)
			}
		})

		It("refuses every call with a revoked agent token with 401", Label(testsupport.Req(24), testsupport.Op("agent.connect"), testsupport.Op("agent.heartbeat"), testsupport.Op("dispatch.ping"), testsupport.Op("agent.disconnect"), testsupport.Op("agent.stop")), func() {
			Expect(svc.RevokeAgentToken(ctx, "env-1")).To(Succeed())
			for _, c := range []struct{ method, path string }{
				{http.MethodPost, "/connect"},
				{http.MethodPost, "/heartbeat"},
				{http.MethodGet, "/ping"},
				{http.MethodPost, "/disconnect"},
				{http.MethodPost, "/stop"},
			} {
				Expect(do(c.method, c.path, agentToken, "").Code).To(Equal(http.StatusUnauthorized), c.path)
			}
			Expect(store.env("env-1").State).To(Equal(state.EnvBound))
		})
	})

	Describe("token identity", Label(testsupport.Op("token.identity"), testsupport.Req(24)), func() {
		It("describes a valid acquisition token, and refuses any other credential with 401", func() {
			token := acquisition("env-1", "job-1")
			rec := do(http.MethodGet, "/token", token, "")
			Expect(rec.Code).To(Equal(http.StatusOK))
			body := decode(rec)
			Expect(body).To(HaveKeyWithValue("organization_slug", "acme"))
			Expect(body).To(HaveKey("cluster_uuid"))
			Expect(rec.Body.String()).NotTo(ContainSubstring(token))
			agentToken := register(token)["access_token"].(string)
			Expect(do(http.MethodGet, "/token", agentToken, "").Code).To(Equal(http.StatusUnauthorized))
			Expect(do(http.MethodGet, "/token", "bkjat_x.y.z", "").Code).To(Equal(http.StatusUnauthorized))
		})
	})

	It("answers no message that ends in a suffix the agent retries on", Label(testsupport.Op("agent.register"), testsupport.Req(24)), func() {
		suffixes := []string{
			"connection refused", "connection reset by peer", "connection timed out", "operation timed out",
			"no such host", "remote error: handshake failure", "unexpected EOF", "EOF", "http2: client connection lost",
		}
		for _, m := range lifecycle.Messages {
			for _, s := range suffixes {
				Expect(strings.HasSuffix(m, s)).To(BeFalse(), "%q ends in %q", m, s)
			}
		}
	})

	It("refuses intervals that aren't positive", Label(testsupport.Op("agent.register"), testsupport.Req(24)), func() {
		err := lifecycle.Register(edge.New(edge.Options{Credentials: svc}), lifecycle.Options{Intervals: lifecycle.Intervals{Ping: 10, Heartbeat: 0, JobStatus: 5}})
		Expect(err).To(MatchError(ContainSubstring("positive")))
	})
})
