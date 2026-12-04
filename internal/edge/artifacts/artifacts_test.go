package artifacts_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"time"

	"github.com/buildkite/agent/v4/api"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/log"

	"github.com/steading-ai/thresh/internal/creds"
	"github.com/steading-ai/thresh/internal/creds/credstest"
	"github.com/steading-ai/thresh/internal/creds/keys"
	"github.com/steading-ai/thresh/internal/domain/artifact"
	"github.com/steading-ai/thresh/internal/domain/artifact/artifacttest"
	"github.com/steading-ai/thresh/internal/edge"
	"github.com/steading-ai/thresh/internal/edge/artifacts"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("The artifact operations", Label(testsupport.Unit, testsupport.Req(7)), func() {
	var (
		ctx    context.Context
		svc    *creds.Service
		store  *artifacttest.Store
		blobs  *artifacttest.Storage
		router *edge.Router
	)

	do := func(method, path, token string, body any) *httptest.ResponseRecorder {
		GinkgoHelper()
		var r *strings.Reader
		if body != nil {
			b, err := json.Marshal(body)
			Expect(err).NotTo(HaveOccurred())
			r = strings.NewReader(string(b))
		} else {
			r = strings.NewReader("")
		}
		req := httptest.NewRequest(method, "/v3"+path, r)
		req.Header.Set("Authorization", "Token "+token)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		return rec
	}
	jobToken := func(envID, jobID string) string {
		GinkgoHelper()
		t, err := svc.IssueJob(ctx, envID, jobID)
		Expect(err).NotTo(HaveOccurred())
		return t
	}
	// batch is the agent's own request body for n artifacts, the last one
	// above the test's multipart threshold.
	batch := func(id string, n int) *api.ArtifactBatch {
		b := &api.ArtifactBatch{ID: id, UploadDestination: "", MultipartSupported: true}
		for i := range n {
			size := int64(i + 1)
			if i == n-1 {
				size = 20 << 20
			}
			b.Artifacts = append(b.Artifacts, &api.Artifact{
				Path: fmt.Sprintf("dist/%02d.bin", i), AbsolutePath: fmt.Sprintf("/work/dist/%02d.bin", i), FileSize: size,
				Sha1Sum: strings.Repeat("a", 40), Sha256Sum: strings.Repeat("b", 64), ContentType: "application/octet-stream",
			})
		}
		return b
	}
	create := func(token, jobID string, b *api.ArtifactBatch) api.ArtifactBatchCreateResponse {
		GinkgoHelper()
		rec := do(http.MethodPost, "/jobs/"+jobID+"/artifacts", token, b)
		Expect(rec.Code).To(BeNumerically("<", 300), rec.Body.String())
		var out api.ArtifactBatchCreateResponse
		Expect(json.Unmarshal(rec.Body.Bytes(), &out)).To(Succeed())
		return out
	}
	states := func(state string, ids ...string) api.ArtifactBatchUpdateRequest {
		var r api.ArtifactBatchUpdateRequest
		for _, id := range ids {
			r.Artifacts = append(r.Artifacts, api.ArtifactState{ID: id, State: state})
		}
		return r
	}
	search := func(token, buildID, query string) (*httptest.ResponseRecorder, []*api.Artifact) {
		GinkgoHelper()
		q := url.Values{"query": {query}, "state": {"finished"}}
		rec := do(http.MethodGet, "/builds/"+buildID+"/artifacts/search?"+q.Encode(), token, nil)
		var out []*api.Artifact
		if rec.Code == http.StatusOK {
			Expect(json.Unmarshal(rec.Body.Bytes(), &out)).To(Succeed(), rec.Body.String())
		}
		return rec, out
	}

	BeforeEach(func() {
		testsupport.ForbidNetwork()
		ctx = context.Background()
		local, err := keys.OpenLocal(filepath.Join(GinkgoT().TempDir(), "signing.pem"))
		Expect(err).NotTo(HaveOccurred())
		svc = &creds.Service{Records: credstest.NewRecords(), Keys: local, SigningKey: local.ID()}
		store, blobs = artifacttest.NewStore(), artifacttest.NewStorage()
		store.JobsByID["job-a"] = artifact.Job{ID: "job-a", BuildID: "build-a", StepID: "s1", EnvID: "env-a"}
		store.JobsByID["job-b"] = artifact.Job{ID: "job-b", BuildID: "build-b", StepID: "s1", EnvID: "env-b"}
		store.EnvJobs["env-a"], store.EnvJobs["env-b"] = "job-a", "job-b"
		router = edge.New(edge.Options{Credentials: svc, Log: log.Discard()})
		artifacts.Register(router, artifacts.Options{Log: log.Discard(), Artifacts: &artifact.Service{
			Store: store, Storage: blobs, Threshold: 16 << 20, PartSize: 8 << 20,
		}})
	})

	Describe("artifacts.batch.create", Label(testsupport.Op("artifacts.batch.create")), func() {
		It("answers 30 artifact IDs in request order, and the same IDs for a repeated batch id", Label(testsupport.Req(8)), func() {
			token := jobToken("env-a", "job-a")
			first := create(token, "job-a", batch("0b8c1f3e-6a4d-4e0b-9c43-1f8c2d7a9e11", 30))
			Expect(first.ArtifactIDs).To(HaveLen(30))
			for i, id := range first.ArtifactIDs {
				a, err := store.Artifact(ctx, "build-a", id)
				Expect(err).NotTo(HaveOccurred())
				Expect(a.Path).To(Equal(fmt.Sprintf("dist/%02d.bin", i)))
			}
			again := create(token, "job-a", batch("0b8c1f3e-6a4d-4e0b-9c43-1f8c2d7a9e11", 30))
			Expect(again.ArtifactIDs).To(Equal(first.ArtifactIDs))
			Expect(store.Order).To(HaveLen(30))
		})

		It("gives every artifact usable instructions: a whole form, or parts with unique numbers", func() {
			out := create(jobToken("env-a", "job-a"), "job-a", batch("batch-1", 2))
			Expect(out.InstructionsTemplate).To(BeNil(), "upload_instructions is null")
			small := out.PerArtifactInstructions[out.ArtifactIDs[0]]
			Expect(small).NotTo(BeNil())
			Expect(small.Action.URL).NotTo(BeEmpty())
			Expect(small.Action.Method).To(Equal(http.MethodPost))
			Expect(small.Action.Path).To(Equal("/bucket"))
			Expect(small.Action.FileInput).To(Equal("file"))
			Expect(small.Data).To(HaveKeyWithValue("key", artifact.Key("build-a", "job-a", out.ArtifactIDs[0])))
			Expect(small.Actions).To(BeEmpty())

			large := out.PerArtifactInstructions[out.ArtifactIDs[1]]
			Expect(large.Actions).To(HaveLen(2))
			seen := map[int]bool{}
			for _, a := range large.Actions {
				Expect(a.Method).To(Equal(http.MethodPut))
				Expect(a.URL).NotTo(BeEmpty())
				Expect(seen[a.PartNumber]).To(BeFalse())
				seen[a.PartNumber] = true
			}
		})

		It("answers 409 to a batch id repeated with other artifacts", Label(testsupport.Req(8)), func() {
			token := jobToken("env-a", "job-a")
			create(token, "job-a", batch("batch-1", 1))
			rec := do(http.MethodPost, "/jobs/job-a/artifacts", token, batch("batch-1", 2))
			Expect(rec.Code).To(Equal(http.StatusConflict))
			Expect(rec.Body.String()).To(ContainSubstring(artifacts.MsgConflict))
		})

		It("refuses a body that isn't JSON, and a batch over 30, with a 4xx the agent doesn't retry", func() {
			token := jobToken("env-a", "job-a")
			req := httptest.NewRequest(http.MethodPost, "/v3/jobs/job-a/artifacts", strings.NewReader("{"))
			req.Header.Set("Authorization", "Token "+token)
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, req)
			Expect(rec.Code).To(Equal(http.StatusBadRequest))
			Expect(do(http.MethodPost, "/jobs/job-a/artifacts", token, batch("big", 31)).Code).To(Equal(http.StatusUnprocessableEntity))
		})
	})

	Describe("artifacts.batch.update", Label(testsupport.Op("artifacts.batch.update"), testsupport.Req(8)), func() {
		It("accepts finished twice, and error twice for a multipart artifact, aborting it once", func() {
			token := jobToken("env-a", "job-a")
			out := create(token, "job-a", batch("batch-1", 2))
			form, parts := out.ArtifactIDs[0], out.ArtifactIDs[1]
			for range 2 {
				Expect(do(http.MethodPut, "/jobs/job-a/artifacts", token, states("finished", form)).Code).To(BeNumerically("<", 300))
			}
			failed := api.ArtifactBatchUpdateRequest{Artifacts: []api.ArtifactState{{
				ID: parts, State: "error", Multipart: true, MultipartETags: []api.ArtifactPartETag{{PartNumber: 1, ETag: `"e1"`}},
			}}}
			for range 2 {
				Expect(do(http.MethodPut, "/jobs/job-a/artifacts", token, failed).Code).To(BeNumerically("<", 300))
			}
			Expect(blobs.Aborted).To(Equal(map[string]int{"upload-1": 1}))
			Expect(store.State(form)).To(Equal(artifact.Finished))
			Expect(store.State(parts)).To(Equal(artifact.Error))
		})

		It("answers 409 to finishing an artifact the agent reported failed", func() {
			token := jobToken("env-a", "job-a")
			out := create(token, "job-a", batch("batch-1", 1))
			Expect(do(http.MethodPut, "/jobs/job-a/artifacts", token, states("error", out.ArtifactIDs[0])).Code).To(BeNumerically("<", 300))
			Expect(do(http.MethodPut, "/jobs/job-a/artifacts", token, states("finished", out.ArtifactIDs[0])).Code).To(Equal(http.StatusConflict))
		})

		It("completes a multipart artifact from the part ETags the agent reports", func() {
			token := jobToken("env-a", "job-a")
			out := create(token, "job-a", batch("batch-1", 1))
			done := api.ArtifactBatchUpdateRequest{Artifacts: []api.ArtifactState{{
				ID: out.ArtifactIDs[0], State: "finished", Multipart: true,
				MultipartETags: []api.ArtifactPartETag{{PartNumber: 1, ETag: `"e1"`}, {PartNumber: 2, ETag: `"e2"`}},
			}}}
			Expect(do(http.MethodPut, "/jobs/job-a/artifacts", token, done).Code).To(BeNumerically("<", 300))
			Expect(blobs.Completed).To(HaveKeyWithValue("upload-1", []artifact.Part{{Number: 1, ETag: `"e1"`}, {Number: 2, ETag: `"e2"`}}))
		})
	})

	Describe("artifacts.search", Label(testsupport.Op("artifacts.search"), testsupport.Op("artifacts.storage.download")), func() {
		It("answers a JSON array: empty for an artifact never updated, and the finished one with an RFC 3339 created_at and a URL", func() {
			token := jobToken("env-a", "job-a")
			out := create(token, "job-a", batch("batch-1", 2))
			rec, found := search(token, "build-a", "dist/*")
			Expect(rec.Code).To(Equal(http.StatusOK))
			Expect(strings.TrimSpace(rec.Body.String())).To(Equal("[]"))
			Expect(found).To(BeEmpty())

			Expect(do(http.MethodPut, "/jobs/job-a/artifacts", token, states("finished", out.ArtifactIDs[0])).Code).To(BeNumerically("<", 300))
			_, found = search(token, "build-a", "dist/*")
			Expect(found).To(HaveLen(1))
			Expect(found[0].ID).To(Equal(out.ArtifactIDs[0]))
			Expect(found[0].JobID).To(Equal("job-a"))
			Expect(found[0].Path).To(Equal("dist/00.bin"))
			Expect(found[0].Sha256Sum).To(Equal(strings.Repeat("b", 64)))
			Expect(found[0].URL).To(ContainSubstring(artifact.Key("build-a", "job-a", out.ArtifactIDs[0])))
			Expect(found[0].CreatedAt).To(BeTemporally("~", time.Now(), time.Minute))
		})
	})

	Describe("negative authorization", Label(testsupport.Req(25), testsupport.Op("artifacts.batch.create"), testsupport.Op("artifacts.search")), func() {
		It("answers 403 to build A's job token on build B's job or an unknown artifact, and to an agent token on another environment's job", func() {
			a := jobToken("env-a", "job-a")
			Expect(do(http.MethodPost, "/jobs/job-b/artifacts", a, batch("batch-1", 1)).Code).To(Equal(http.StatusForbidden))
			Expect(do(http.MethodPut, "/jobs/job-b/artifacts", a, states("finished", "x")).Code).To(Equal(http.StatusForbidden))
			Expect(do(http.MethodPut, "/jobs/job-a/artifacts", a, states("finished", "unknown")).Code).To(Equal(http.StatusForbidden))
			agentA, err := svc.IssueAgent(ctx, "env-a")
			Expect(err).NotTo(HaveOccurred())
			Expect(do(http.MethodPost, "/jobs/job-b/artifacts", agentA, batch("batch-1", 1)).Code).To(Equal(http.StatusForbidden))
			Expect(do(http.MethodPost, "/jobs/job-a/artifacts", agentA, batch("batch-1", 1)).Code).To(BeNumerically("<", 300))
			Expect(store.Order).To(HaveLen(1), "only the own job's artifact was created")
		})

		It("refuses build A's job token a search of build B, as docs/security.md lets a job read only its own build", func() {
			b := jobToken("env-b", "job-b")
			out := create(b, "job-b", batch("batch-1", 2))
			Expect(do(http.MethodPut, "/jobs/job-b/artifacts", b, states("finished", out.ArtifactIDs[0])).Code).To(BeNumerically("<", 300))
			rec, _ := search(jobToken("env-a", "job-a"), "build-b", "*")
			Expect(rec.Code).To(Equal(http.StatusForbidden))
			rec, found := search(b, "build-b", "**")
			Expect(rec.Code).To(Equal(http.StatusOK))
			Expect(found).To(HaveLen(1))
		})

		It("refuses a request with no credential", func() {
			Expect(do(http.MethodGet, "/builds/build-a/artifacts/search?query=x", "", nil).Code).To(Equal(http.StatusUnauthorized))
		})
	})

	It("answers no message that ends in a suffix the agent retries on", func() {
		// docs/specs/006-job-acquisition.md "Retry".
		suffixes := []string{
			"connection refused", "connection reset by peer", "connection timed out", "operation timed out",
			"no such host", "remote error: handshake failure", "unexpected EOF", "EOF", "http2: client connection lost",
		}
		for _, m := range artifacts.Messages {
			for _, s := range suffixes {
				Expect(strings.HasSuffix(m, s)).To(BeFalse(), "%q ends in %q", m, s)
			}
		}
	})
})
