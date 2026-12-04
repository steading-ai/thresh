package metadata_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"time"

	"github.com/buildkite/agent/v4/api"
	"github.com/buildkite/agent/v4/logger"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/creds"
	"github.com/steading-ai/thresh/internal/creds/credstest"
	"github.com/steading-ai/thresh/internal/creds/keys"
	"github.com/steading-ai/thresh/internal/domain/metadata"
	"github.com/steading-ai/thresh/internal/domain/metadata/metadatatest"
	"github.com/steading-ai/thresh/internal/edge"
	edgemetadata "github.com/steading-ai/thresh/internal/edge/metadata"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// inProcess sends a client's requests to the router without a network,
// with the Authorization header the agent's own transport sets: the agent
// leaves authorization to a client it is given.
type inProcess struct {
	h     http.Handler
	token string
}

func (t inProcess) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", "Token "+t.token)
	rec := httptest.NewRecorder()
	t.h.ServeHTTP(rec, r)
	resp := rec.Result()
	resp.Request = r
	return resp, nil
}

// agentClient is the pinned agent's API client, sending token to h.
func agentClient(h http.Handler, token string) *api.Client {
	return api.NewClient(logger.Discard, api.Config{
		Endpoint: "http://edge.invalid" + edge.Base + "/", Token: token,
		HTTPClient: &http.Client{Transport: inProcess{h, token}},
	})
}

// The job and build IDs carry `.` and `/`, which the agent escapes as
// Rails does, so every spec also proves the router decodes them.
const (
	jobA1  = "job.a1/x"
	jobA2  = "job.a2"
	jobB1  = "job.b1"
	buildA = "build.A/1"
	buildB = "build.B"
)

var _ = Describe("The meta-data operations", Label(testsupport.Unit, testsupport.Req(7)), func() {
	var (
		ctx    context.Context
		store  *metadatatest.Store
		svc    *creds.Service
		router *edge.Router
	)

	// client is the pinned agent's API client with jobID's job token.
	client := func(envID, jobID string) *api.Client {
		GinkgoHelper()
		token, err := svc.IssueJob(ctx, envID, jobID)
		Expect(err).NotTo(HaveOccurred())
		return agentClient(router, token)
	}
	status := func(resp *api.Response, err error) int {
		GinkgoHelper()
		Expect(err).To(HaveOccurred())
		var er *api.ErrorResponse
		Expect(errors.As(err, &er)).To(BeTrue(), err.Error())
		return resp.StatusCode
	}

	BeforeEach(func() {
		testsupport.ForbidNetwork()
		ctx = context.Background()
		local, err := keys.OpenLocal(filepath.Join(GinkgoT().TempDir(), "signing.pem"))
		Expect(err).NotTo(HaveOccurred())
		svc = &creds.Service{Records: credstest.NewRecords(), Keys: local, SigningKey: local.ID()}
		store = metadatatest.NewStore()
		store.AddJob(metadata.Job{ID: jobA1, BuildID: buildA, EnvID: "env-a1"})
		store.AddJob(metadata.Job{ID: jobA2, BuildID: buildA, EnvID: "env-a2"})
		store.AddJob(metadata.Job{ID: jobB1, BuildID: buildB, EnvID: "env-b1"})
		router = edge.New(edge.Options{Credentials: svc})
		edgemetadata.Register(router, edgemetadata.Options{MetaData: &metadata.Service{Store: store}})
	})

	It("answers every message without a suffix the agent retries on", func() {
		for _, m := range edgemetadata.Messages {
			Expect(m).NotTo(HaveSuffix("retry"))
		}
	})

	Describe("metadata.set and metadata.get", Label(testsupport.Op("metadata.set"), testsupport.Op("metadata.get")), func() {
		It("hands a value from one job to another of its build, through Rails-escaped IDs", func() {
			_, err := client("env-a1", jobA1).SetMetaData(ctx, jobA1, &api.MetaData{Key: "release", Value: "1.2.3"})
			Expect(err).NotTo(HaveOccurred())
			a2 := client("env-a2", jobA2)
			for _, scope := range []struct{ kind, id string }{{"job", jobA2}, {"job", jobA1}, {"build", buildA}} {
				m, _, err := a2.GetMetaData(ctx, scope.kind, scope.id, "release")
				Expect(err).NotTo(HaveOccurred(), scope.kind+" "+scope.id)
				Expect(m.Value).To(Equal("1.2.3"))
			}
		})

		It("answers a missing key with 404, the status that lets --default answer", func() {
			_, resp, err := client("env-a1", jobA1).GetMetaData(ctx, "job", jobA1, "missing")
			Expect(status(resp, err)).To(Equal(http.StatusNotFound))
		})

		It("refuses a write over a limit with 422, and writes nothing", func() {
			resp, err := client("env-a1", jobA1).SetMetaData(ctx, jobA1, &api.MetaData{Key: "buildkite:webhook", Value: "x"})
			Expect(status(resp, err)).To(Equal(http.StatusUnprocessableEntity))
			_, err = client("env-a1", jobA1).SetMetaData(ctx, jobA1, &api.MetaData{Key: "k", Value: strings.Repeat("v", metadata.MaxValue+1)})
			Expect(err).To(HaveOccurred())
			Expect(store.Values(buildA)).To(BeEmpty())
		})

		It("accepts the checkout's commit hand-off", Label(testsupport.Op("metadata.exists")), func() {
			c := client("env-a1", jobA1)
			e, _, err := c.ExistsMetaData(ctx, "job", jobA1, metadata.CommitKey)
			Expect(err).NotTo(HaveOccurred())
			Expect(e.Exists).To(BeFalse())
			_, err = c.SetMetaData(ctx, jobA1, &api.MetaData{Key: metadata.CommitKey, Value: "commit abc\nabbrev-commit abc\n"})
			Expect(err).NotTo(HaveOccurred())
			e, _, err = c.ExistsMetaData(ctx, "job", jobA1, metadata.CommitKey)
			Expect(err).NotTo(HaveOccurred())
			Expect(e.Exists).To(BeTrue())
		})
	})

	Describe("metadata.set_batch", Label(testsupport.Op("metadata.set_batch")), func() {
		It("writes every item at once, a repeated key taking its last value", func() {
			_, err := client("env-a1", jobA1).SetMetaDataBatch(ctx, jobA1, &api.MetaDataBatch{Items: []api.MetaData{
				{Key: "a", Value: "1"}, {Key: "b", Value: "x=y"}, {Key: "a", Value: "2"},
			}})
			Expect(err).NotTo(HaveOccurred())
			Expect(store.Values(buildA)).To(Equal(map[string]string{"a": "2", "b": "x=y"}))
			Expect(store.Sets).To(Equal(1))
		})

		It("writes nothing when one item breaks a limit", func() {
			resp, err := client("env-a1", jobA1).SetMetaDataBatch(ctx, jobA1, &api.MetaDataBatch{Items: []api.MetaData{
				{Key: "a", Value: "1"}, {Key: strings.Repeat("k", metadata.MaxKey+1), Value: "2"},
			}})
			Expect(status(resp, err)).To(Equal(http.StatusUnprocessableEntity))
			Expect(store.Values(buildA)).To(BeEmpty())
		})
	})

	Describe("metadata.exists and metadata.keys", Label(testsupport.Op("metadata.exists"), testsupport.Op("metadata.keys")), func() {
		It("answers decodable JSON on job and build paths, with or without keys", func() {
			c := client("env-a2", jobA2)
			for _, scope := range []struct{ kind, id string }{{"job", jobA1}, {"build", buildA}} {
				keys, _, err := c.MetaDataKeys(ctx, scope.kind, scope.id)
				Expect(err).NotTo(HaveOccurred())
				Expect(keys).To(BeEmpty())
				e, _, err := c.ExistsMetaData(ctx, scope.kind, scope.id, "b")
				Expect(err).NotTo(HaveOccurred())
				Expect(e.Exists).To(BeFalse())
			}
			_, err := c.SetMetaDataBatch(ctx, jobA2, &api.MetaDataBatch{Items: []api.MetaData{{Key: "b", Value: "1"}, {Key: "a", Value: "2"}}})
			Expect(err).NotTo(HaveOccurred())
			for _, scope := range []struct{ kind, id string }{{"job", jobA1}, {"build", buildA}} {
				keys, _, err := c.MetaDataKeys(ctx, scope.kind, scope.id)
				Expect(err).NotTo(HaveOccurred())
				Expect(keys).To(Equal([]string{"a", "b"}))
				e, _, err := c.ExistsMetaData(ctx, scope.kind, scope.id, "b")
				Expect(err).NotTo(HaveOccurred())
				Expect(e.Exists).To(BeTrue())
			}
		})
	})

	Describe("negative authorization", Label(testsupport.Req(25), testsupport.Op("metadata.get"), testsupport.Op("metadata.set"), testsupport.Op("metadata.set_batch"), testsupport.Op("metadata.exists"), testsupport.Op("metadata.keys")), func() {
		BeforeEach(func() {
			_, err := client("env-b1", jobB1).SetMetaData(ctx, jobB1, &api.MetaData{Key: "release", Value: "B"})
			Expect(err).NotTo(HaveOccurred())
		})

		It("answers 403 to a job of build A reaching build B, and leaves B's value unchanged", func() {
			a := client("env-a1", jobA1)
			_, resp, err := a.GetMetaData(ctx, "build", buildB, "release")
			Expect(status(resp, err)).To(Equal(http.StatusForbidden))
			_, resp, err = a.GetMetaData(ctx, "job", jobB1, "release")
			Expect(status(resp, err)).To(Equal(http.StatusForbidden))
			_, resp, err = a.ExistsMetaData(ctx, "build", buildB, "release")
			Expect(status(resp, err)).To(Equal(http.StatusForbidden))
			_, resp, err = a.MetaDataKeys(ctx, "job", jobB1)
			Expect(status(resp, err)).To(Equal(http.StatusForbidden))
			resp, err = a.SetMetaData(ctx, jobB1, &api.MetaData{Key: "release", Value: "A"})
			Expect(status(resp, err)).To(Equal(http.StatusForbidden))
			resp, err = a.SetMetaDataBatch(ctx, jobB1, &api.MetaDataBatch{Items: []api.MetaData{{Key: "release", Value: "A"}}})
			Expect(status(resp, err)).To(Equal(http.StatusForbidden))
			Expect(store.Values(buildB)).To(Equal(map[string]string{"release": "B"}))
		})

		It("answers an unknown ID with 403, so --default never hides a wrong ID (Q-011-03)", func() {
			a := client("env-a1", jobA1)
			_, resp, err := a.GetMetaData(ctx, "build", "no-such-build", "release")
			Expect(status(resp, err)).To(Equal(http.StatusForbidden))
			_, resp, err = a.GetMetaData(ctx, "job", "no-such-job", "release")
			Expect(status(resp, err)).To(Equal(http.StatusForbidden))
		})

		It("answers an empty ID with 404, as the router answers any path not in clean form", func() {
			_, resp, err := client("env-a1", jobA1).GetMetaData(ctx, "job", "", "release")
			Expect(status(resp, err)).To(Equal(http.StatusNotFound))
			Expect(resp.Request.URL.EscapedPath()).To(Equal(edge.Base + "/jobs//data/get"))
		})

		It("serves an agent access token for its environment's job's build, and refuses another kind with 401", func() {
			token, err := svc.IssueAgent(ctx, "env-a1")
			Expect(err).NotTo(HaveOccurred())
			agent := agentClient(router, token)
			_, err = agent.SetMetaData(ctx, jobA1, &api.MetaData{Key: "by", Value: "agent"})
			Expect(err).NotTo(HaveOccurred())
			m, _, err := agent.GetMetaData(ctx, "build", buildA, "by")
			Expect(err).NotTo(HaveOccurred())
			Expect(m.Value).To(Equal("agent"))
			_, resp, err := agent.GetMetaData(ctx, "build", buildB, "release")
			Expect(status(resp, err)).To(Equal(http.StatusForbidden))

			acquisition, err := svc.IssueAcquisition(ctx, "env-a1", jobA1, time.Now().Add(time.Hour))
			Expect(err).NotTo(HaveOccurred())
			_, resp, err = agentClient(router, acquisition).GetMetaData(ctx, "build", buildA, "by")
			Expect(status(resp, err)).To(Equal(http.StatusUnauthorized))
		})

		It("answers 401 to a request without a valid token", func() {
			c := agentClient(router, "bkaj_nope")
			_, resp, err := c.GetMetaData(ctx, "build", buildA, "release")
			Expect(status(resp, err)).To(Equal(http.StatusUnauthorized))
		})
	})
})
