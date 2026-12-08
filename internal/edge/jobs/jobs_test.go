package jobs_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"

	"github.com/buildkite/agent/v4/api"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/log"

	"github.com/steading-ai/thresh/internal/creds"
	"github.com/steading-ai/thresh/internal/creds/credstest"
	"github.com/steading-ai/thresh/internal/creds/keys"
	"github.com/steading-ai/thresh/internal/domain/job"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/edge"
	"github.com/steading-ai/thresh/internal/edge/jobs"
	"github.com/steading-ai/thresh/internal/testsupport"
)

const finishBody = `{"exit_status":"0","finished_at":"2026-12-03T10:35:12.5Z","chunks_failed_count":0}`

var _ = Describe("The job operations", Label(testsupport.Unit), func() {
	var (
		ctx    context.Context
		svc    *creds.Service
		store  *memStore
		router *edge.Router
	)

	do := func(method, path, token, body string, header ...string) *httptest.ResponseRecorder {
		var r io.Reader
		if body != "" {
			r = strings.NewReader(body)
		}
		req := httptest.NewRequest(method, "/v3"+path, r)
		req.Header.Set("Authorization", "Token "+token)
		for i := 0; i+1 < len(header); i += 2 {
			req.Header.Set(header[i], header[i+1])
		}
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		return rec
	}
	agentToken := func(envID string) string {
		GinkgoHelper()
		t, err := svc.IssueAgent(ctx, envID)
		Expect(err).NotTo(HaveOccurred())
		return t
	}
	acquire := func(token, jobID string) api.Job {
		GinkgoHelper()
		rec := do(http.MethodPut, "/jobs/"+jobID+"/acquire", token, "", "X-Buildkite-Lock-Acquire-Job", "1")
		Expect(rec.Code).To(Equal(http.StatusOK), rec.Body.String())
		var j api.Job
		Expect(json.Unmarshal(rec.Body.Bytes(), &j)).To(Succeed(), rec.Body.String())
		return j
	}
	message := func(rec *httptest.ResponseRecorder) string {
		GinkgoHelper()
		var m struct{ Message string }
		Expect(json.Unmarshal(rec.Body.Bytes(), &m)).To(Succeed())
		return m.Message
	}

	BeforeEach(func() {
		testsupport.ForbidNetwork()
		ctx = context.Background()
		local, err := keys.OpenLocal(filepath.Join(GinkgoT().TempDir(), "signing.pem"))
		Expect(err).NotTo(HaveOccurred())
		svc = &creds.Service{Records: credstest.NewRecords(), Keys: local, SigningKey: local.ID()}
		store = newMemStore()
		store.seed("env-1", state.EnvBound, "job-1", state.JobProvisioning)
		store.seed("env-2", state.EnvBound, "job-2", state.JobProvisioning)
		router = edge.New(edge.Options{Credentials: svc, Log: log.Discard()})
		jobs.Register(router, jobs.Options{Log: log.Discard(), Jobs: &job.Service{
			Store: store, Tokens: svc,
			Org: job.Org{Slug: "acme", ChunksMaxSizeBytes: job.ChunksMaxSizeBytes, ChunksIntervalSeconds: 1, LogMaxSizeBytes: 1 << 30},
		}})
	})

	Describe("acquire", Label(testsupport.Op("job.acquire"), testsupport.Req(9)), func() {
		It("answers a payload the agent's own types decode, with the env the bootstrap requires", Label(testsupport.Req(9)), func() {
			j := acquire(agentToken("env-1"), "job-1")
			Expect(j.ID).To(Equal("job-1"))
			Expect(j.Token).To(HavePrefix("bkaj_"))
			Expect(j.ChunksMaxSizeBytes).To(BeNumerically(">", 0))
			Expect(j.ChunksIntervalSeconds).To(BeNumerically(">", 0))
			for _, k := range []string{
				"BUILDKITE_JOB_ID", "BUILDKITE_REPO", "BUILDKITE_COMMIT", "BUILDKITE_BRANCH", "BUILDKITE_AGENT_NAME",
				"BUILDKITE_ORGANIZATION_SLUG", "BUILDKITE_PIPELINE_SLUG", "BUILDKITE_PIPELINE_PROVIDER",
				"BUILDKITE_COMMAND", "BUILDKITE_BUILD_ID", "BUILDKITE_BUILD_NUMBER", "BUILDKITE_STEP_KEY",
				"BUILDKITE_RETRY_COUNT", "BUILDKITE_AGENT_META_DATA_QUEUE",
			} {
				Expect(j.Env).To(HaveKeyWithValue(k, Not(BeEmpty())), k)
			}
			Expect(j.Env).To(HaveKeyWithValue("BUILDKITE_REPO", "https://example.com/app.git"), "Thresh's variables win over a step's")
			Expect(j.Env).To(HaveKeyWithValue("FOO", "bar"))
			Expect(j.Env).To(HaveKeyWithValue("BUILDKITE_AGENT_META_DATA_QUEUE", "linux"))
			Expect(j.Env).To(HaveKeyWithValue("BUILDKITE_RETRY_COUNT", "0"))
			Expect(j.Step.Command).To(Equal("make test"))
			Expect(j.Step.ArtifactPaths).To(ConsistOf("out/*.log"))
			Expect(store.job("job-1").State).To(Equal(state.JobAcquired))
		})

		It("gives the job to exactly one owner under 20 concurrent acquires, and refuses 5 foreign ones with 422", Label(testsupport.Req(9)), func() {
			owner, foreign := agentToken("env-1"), agentToken("env-2")
			var wg sync.WaitGroup
			var mu sync.Mutex
			var ids []string
			var foreignCodes []int
			for i := range 25 {
				wg.Go(func() {
					defer GinkgoRecover()
					token := owner
					if i >= 20 {
						token = foreign
					}
					rec := do(http.MethodPut, "/jobs/job-1/acquire", token, "")
					mu.Lock()
					defer mu.Unlock()
					if token == foreign {
						foreignCodes = append(foreignCodes, rec.Code)
						return
					}
					Expect(rec.Code).To(Equal(http.StatusOK), rec.Body.String())
					var j api.Job
					Expect(json.Unmarshal(rec.Body.Bytes(), &j)).To(Succeed())
					ids = append(ids, j.ID)
				})
			}
			wg.Wait()
			Expect(ids).To(HaveLen(20))
			Expect(ids).To(HaveEach("job-1"))
			Expect(foreignCodes).To(HaveLen(5))
			Expect(foreignCodes).To(HaveEach(http.StatusUnprocessableEntity))
			Expect(store.transitions["job-1"]).To(Equal(1))
			Expect(store.job("job-1").Version).To(Equal(state.First.Next()))
		})

		It("answers 423 with plain decimal Retry-After seconds while the job isn't runnable", func() {
			store.seed("env-3", state.EnvBound, "job-3", state.JobWaiting)
			for seq, want := range map[string]string{"": "1", "0": "1", "3": "8", "6": "30"} {
				rec := do(http.MethodPut, "/jobs/job-3/acquire", agentToken("env-3"), "", "X-Buildkite-Backoff-Sequence", seq)
				Expect(rec.Code).To(Equal(http.StatusLocked))
				Expect(rec.Header().Get("Retry-After")).To(MatchRegexp(`^[0-9]+(\.[0-9]+)?$`))
				Expect(rec.Header().Get("Retry-After")).To(Equal(want), seq)
			}
			Expect(store.job("job-3").State).To(Equal(state.JobWaiting))
		})

		It("answers 422 for an unknown job, and a job canceled before it started", func() {
			Expect(do(http.MethodPut, "/jobs/nope/acquire", agentToken("env-1"), "").Code).To(Equal(http.StatusUnprocessableEntity))
			store.set("job-2", state.JobCanceling)
			Expect(do(http.MethodPut, "/jobs/job-2/acquire", agentToken("env-2"), "").Code).To(Equal(http.StatusUnprocessableEntity))
		})

		It("refuses acquire with a job token with 401", Label(testsupport.Req(25)), func() {
			token, err := svc.IssueJob(ctx, "env-1", "job-1")
			Expect(err).NotTo(HaveOccurred())
			Expect(do(http.MethodPut, "/jobs/job-1/acquire", token, "").Code).To(Equal(http.StatusUnauthorized))
		})

		It("answers 422 for a canceled job, and for an environment that isn't bound", func() {
			store.set("job-1", state.JobCanceled)
			rec := do(http.MethodPut, "/jobs/job-1/acquire", agentToken("env-1"), "")
			Expect(rec.Code).To(Equal(http.StatusUnprocessableEntity))
			Expect(message(rec)).To(Equal(jobs.MsgNotAcquirable))
			store.seed("env-3", state.EnvDraining, "job-3", state.JobProvisioning)
			Expect(do(http.MethodPut, "/jobs/job-3/acquire", agentToken("env-3"), "").Code).To(Equal(http.StatusUnprocessableEntity))
		})

		It("spends the environment's acquisition token", Label(testsupport.Req(24)), func() {
			acq, err := svc.IssueAcquisition(ctx, "env-1", "job-1", timeIn(1))
			Expect(err).NotTo(HaveOccurred())
			acquire(agentToken("env-1"), "job-1")
			_, err = svc.VerifyAcquisition(ctx, acq)
			Expect(err).To(MatchError(creds.ErrTokenUsed))
		})
	})

	Describe("with an acquired job", func() {
		var jobToken string

		BeforeEach(func() {
			jobToken = acquire(agentToken("env-1"), "job-1").Token
		})

		It("accepts a start replayed with the same started_at, recording one transition", Label(testsupport.Op("job.start"), testsupport.Req(8)), func() {
			for range 2 {
				Expect(do(http.MethodPut, "/jobs/job-1/start", jobToken, `{"started_at":"2026-12-03T10:30:00.1Z"}`).Code).To(Equal(http.StatusOK))
			}
			Expect(store.job("job-1").State).To(Equal(state.JobRunning))
			Expect(store.transitions["job-1"]).To(Equal(2), "acquire and start")
			Expect(do(http.MethodPut, "/jobs/job-1/start", jobToken, `{"started_at":"2026-12-03T10:31:00Z"}`).Code).To(Equal(http.StatusUnprocessableEntity))
		})

		It("refuses a start for a canceling job with 422 and ends it canceled", Label(testsupport.Op("job.start"), testsupport.Req(2)), func() {
			store.set("job-1", state.JobCanceling)
			rec := do(http.MethodPut, "/jobs/job-1/start", jobToken, `{"started_at":"2026-12-03T10:30:00Z"}`)
			Expect(rec.Code).To(Equal(http.StatusUnprocessableEntity))
			Expect(store.job("job-1").State).To(Equal(state.JobCanceled))
		})

		It("accepts a start replayed after a cancel, and keeps the job canceling", Label(testsupport.Op("job.start"), testsupport.Req(8)), func() {
			body := `{"started_at":"2026-12-03T10:30:00Z"}`
			Expect(do(http.MethodPut, "/jobs/job-1/start", jobToken, body).Code).To(Equal(http.StatusOK))
			store.set("job-1", state.JobCanceling)
			Expect(do(http.MethodPut, "/jobs/job-1/start", jobToken, body).Code).To(Equal(http.StatusOK))
			Expect(store.job("job-1").State).To(Equal(state.JobCanceling))
			Expect(do(http.MethodPut, "/jobs/job-1/acquire", agentToken("env-1"), "").Code).To(Equal(http.StatusOK), "its owner may still replay acquire")
		})

		It("refuses a start or finish without its required fields with 400", Label(testsupport.Op("job.start"), testsupport.Op("job.finish"), testsupport.Req(2)), func() {
			Expect(do(http.MethodPut, "/jobs/job-1/start", jobToken, `{}`).Code).To(Equal(http.StatusBadRequest))
			Expect(do(http.MethodPut, "/jobs/job-1/start", jobToken, `{"started_at":"2026-12-03T10:30:00Z"}`).Code).To(Equal(http.StatusOK))
			for _, body := range []string{
				`{}`, `{"exit_status":"","finished_at":"2026-12-03T10:35:12.5Z"}`,
				`{"exit_status":"zero","finished_at":"2026-12-03T10:35:12.5Z"}`, `{"exit_status":"0"}`,
			} {
				Expect(do(http.MethodPut, "/jobs/job-1/finish", jobToken, body).Code).To(Equal(http.StatusBadRequest), body)
			}
			Expect(store.job("job-1").State).To(Equal(state.JobRunning))
		})

		It("tells the agent canceling through job.state, and running otherwise", Label(testsupport.Op("job.state"), testsupport.Req(2)), func() {
			rec := do(http.MethodGet, "/jobs/job-1", jobToken, "")
			Expect(rec.Code).To(Equal(http.StatusOK))
			Expect(rec.Body.String()).To(MatchJSON(`{"state":"running"}`))
			store.set("job-1", state.JobCanceling)
			Expect(do(http.MethodGet, "/jobs/job-1", jobToken, "").Body.String()).To(MatchJSON(`{"state":"canceling"}`))
		})

		It("completes the job on finish, accepts an identical replay and refuses a different one", Label(testsupport.Op("job.finish"), testsupport.Req(2), testsupport.Req(8)), func() {
			Expect(do(http.MethodPut, "/jobs/job-1/start", jobToken, `{"started_at":"2026-12-03T10:30:00Z"}`).Code).To(Equal(http.StatusOK))
			Expect(do(http.MethodPut, "/jobs/job-1/finish", jobToken, finishBody).Code).To(Equal(http.StatusOK))
			Expect(store.job("job-1").State).To(Equal(state.JobFinished))

			By("the outcome revokes the job token for everything but finish")
			Expect(svc.RevokeJobToken(ctx, "env-1", "job-1")).To(Succeed())
			Expect(do(http.MethodPut, "/jobs/job-1/finish", jobToken, finishBody).Code).To(Equal(http.StatusOK))
			Expect(store.transitions["job-1"]).To(Equal(3), "acquire, start and finish")
			rec := do(http.MethodPut, "/jobs/job-1/finish", jobToken, `{"exit_status":"1","finished_at":"2026-12-03T10:35:12.5Z","chunks_failed_count":0}`)
			Expect(rec.Code).To(Equal(http.StatusUnprocessableEntity))
			Expect(do(http.MethodGet, "/jobs/job-1", jobToken, "").Code).To(Equal(http.StatusUnauthorized))
		})

		It("refuses a late finish from a lost job's environment, with 422 while it drains and 401 once it is gone, and leaves the job lost",
			Label(testsupport.Op("job.finish"), testsupport.Req(21), testsupport.Req(2)), func() {
				Expect(do(http.MethodPut, "/jobs/job-1/start", jobToken, `{"started_at":"2026-12-03T10:30:00Z"}`).Code).To(Equal(http.StatusOK))
				Expect((&job.Service{Store: store}).Lose(ctx, "job-1", "env-1", state.JobHeartbeatLoss)).To(Succeed())
				lost := store.job("job-1")
				Expect(lost.State).To(Equal(state.JobLost))
				Expect(lost.Finish.ExitStatus).To(Equal(job.LostExitStatus))

				By("the outcome revokes the job token for everything but finish, which the lost job refuses")
				Expect(svc.RevokeJobToken(ctx, "env-1", "job-1")).To(Succeed())
				Expect(do(http.MethodPut, "/jobs/job-1/finish", jobToken, finishBody).Code).To(Equal(http.StatusUnprocessableEntity))

				By("the environment's end revokes every token")
				Expect(svc.RevokeAgentToken(ctx, "env-1")).To(Succeed())
				Expect(do(http.MethodPut, "/jobs/job-1/finish", jobToken, finishBody).Code).To(Equal(http.StatusUnauthorized))
				Expect(store.job("job-1")).To(Equal(lost), "nothing revives it")
			})

		It("answers the owner's acquire again with the same job (R9)", Label(testsupport.Op("job.acquire"), testsupport.Req(9)), func() {
			again := acquire(agentToken("env-1"), "job-1")
			Expect(again.ID).To(Equal("job-1"))
			Expect(again.Token).NotTo(BeEmpty())
			Expect(store.transitions["job-1"]).To(Equal(1))
		})

		It("refuses another job's token with 403, and a revoked token and another environment's agent token with 401",
			Label(testsupport.Op("job.start"), testsupport.Op("job.state"), testsupport.Op("job.finish"), testsupport.Req(24), testsupport.Req(25)), func() {
				other := acquire(agentToken("env-2"), "job-2").Token
				calls := []struct{ method, path, body string }{
					{http.MethodPut, "/jobs/job-1/start", `{"started_at":"2026-12-03T10:30:00Z"}`},
					{http.MethodGet, "/jobs/job-1", ""},
					{http.MethodPut, "/jobs/job-1/finish", finishBody},
				}
				for _, c := range calls {
					Expect(do(c.method, c.path, other, c.body).Code).To(Equal(http.StatusForbidden), "other job's token on "+c.path)
					Expect(do(c.method, c.path, agentToken("env-2"), c.body).Code).To(Equal(http.StatusUnauthorized), "other env's agent token on "+c.path)
				}
				Expect(svc.RevokeAgentToken(ctx, "env-1")).To(Succeed())
				for _, c := range calls {
					Expect(do(c.method, c.path, jobToken, c.body).Code).To(Equal(http.StatusUnauthorized), "revoked token on "+c.path)
				}
				Expect(store.job("job-1").State).To(Equal(state.JobAcquired))
			})
	})

	It("answers no message that ends in a suffix the agent retries on", Label(testsupport.Op("job.acquire"), testsupport.Req(9)), func() {
		suffixes := []string{
			"connection refused", "connection reset by peer", "connection timed out", "operation timed out",
			"no such host", "remote error: handshake failure", "unexpected EOF", "EOF", "http2: client connection lost",
		}
		for _, m := range jobs.Messages {
			for _, s := range suffixes {
				Expect(strings.HasSuffix(m, s)).To(BeFalse(), "%q ends in %q", m, s)
			}
		}
	})
})
