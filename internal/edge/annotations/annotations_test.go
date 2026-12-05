package annotations_test

import (
	"context"
	"errors"
	"net/http"
	"path/filepath"
	"strings"
	"time"

	"github.com/buildkite/agent/v4/api"
	"github.com/buildkite/agent/v4/logger"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/log"

	"github.com/steading-ai/thresh/internal/creds"
	"github.com/steading-ai/thresh/internal/creds/credstest"
	"github.com/steading-ai/thresh/internal/creds/keys"
	"github.com/steading-ai/thresh/internal/domain/annotation"
	"github.com/steading-ai/thresh/internal/domain/annotation/annotationtest"
	"github.com/steading-ai/thresh/internal/edge"
	edgeannotations "github.com/steading-ai/thresh/internal/edge/annotations"
	"github.com/steading-ai/thresh/internal/edge/edgetest"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// agentClient is the pinned agent's API client, sending token to h.
func agentClient(h http.Handler, token string) *api.Client {
	return api.NewClient(logger.Discard, api.Config{
		Endpoint: "http://edge.invalid" + edge.Base + "/", Token: token,
		HTTPClient: &http.Client{Transport: edgetest.Transport(h, token)},
	})
}

// The job IDs and contexts carry `.` and `/`, which the agent escapes as
// Rails does, so every spec also proves the router decodes them.
const (
	jobA1  = "job.a1/x"
	jobA2  = "job.a2"
	jobB1  = "job.b1"
	buildA = "build.A/1"
	buildB = "build.B"
)

var _ = Describe("The annotation operations", Label(testsupport.Unit, testsupport.Req(7)), func() {
	var (
		ctx    context.Context
		store  *annotationtest.Store
		svc    *creds.Service
		router *edge.Router
	)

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
	body := func(k annotation.Key) string {
		GinkgoHelper()
		a, err := store.Get(ctx, k)
		Expect(err).NotTo(HaveOccurred())
		return a.Body
	}

	BeforeEach(func() {
		testsupport.ForbidNetwork()
		ctx = context.Background()
		local, err := keys.OpenLocal(filepath.Join(GinkgoT().TempDir(), "signing.pem"))
		Expect(err).NotTo(HaveOccurred())
		svc = &creds.Service{Records: credstest.NewRecords(), Keys: local, SigningKey: local.ID()}
		store = annotationtest.NewStore()
		store.AddJob(annotation.Job{ID: jobA1, BuildID: buildA}, "env-a1")
		store.AddJob(annotation.Job{ID: jobA2, BuildID: buildA}, "env-a2")
		store.AddJob(annotation.Job{ID: jobB1, BuildID: buildB}, "env-b1")
		router = edge.New(edge.Options{Credentials: svc, Log: log.Discard()})
		edgeannotations.Register(router, edgeannotations.Options{Annotations: &annotation.Service{Store: store}})
	})

	It("answers every message without a suffix the agent retries on", func() {
		for _, m := range edgeannotations.Messages {
			Expect(m).NotTo(HaveSuffix("retry"))
		}
	})

	Describe("annotations.create", Label(testsupport.Op("annotations.create")), func() {
		It("creates, appends to and restyles an annotation whose context the agent Rails-escapes", func() {
			a := client("env-a1", jobA1)
			resp, err := a.Annotate(ctx, jobA1, &api.Annotation{Body: "hello", Context: "c.1/x", Style: "info", Priority: 3, Scope: "build"})
			Expect(err).NotTo(HaveOccurred())
			Expect(resp.StatusCode).To(Equal(http.StatusNoContent))
			_, err = a.Annotate(ctx, jobA1, &api.Annotation{Body: " world", Context: "c.1/x", Append: true, Priority: 3, Scope: "build"})
			Expect(err).NotTo(HaveOccurred())
			_, err = a.Annotate(ctx, jobA1, &api.Annotation{Context: "c.1/x", Style: "error", Priority: 3, Scope: "build"})
			Expect(err).NotTo(HaveOccurred())
			got, err := store.Get(ctx, annotation.Key{BuildID: buildA, Context: "c.1/x"})
			Expect(err).NotTo(HaveOccurred())
			Expect(got.Body).To(Equal("hello world"))
			Expect(got.Style).To(Equal(annotation.StyleError))
		})

		It("names an annotation without a context default, and takes a request with every field omitted but the body", func() {
			_, err := client("env-a1", jobA1).Annotate(ctx, jobA1, &api.Annotation{Body: "x"})
			Expect(err).NotTo(HaveOccurred())
			Expect(body(annotation.Key{BuildID: buildA, Context: "default"})).To(Equal("x"))
		})

		It("accepts a body of exactly 1 MiB, and refuses one byte more with 422", func() {
			a := client("env-a1", jobA1)
			_, err := a.Annotate(ctx, jobA1, &api.Annotation{Body: strings.Repeat("<", annotation.MaxBody), Context: "big"})
			Expect(err).NotTo(HaveOccurred(), "Go's JSON escapes < as \\u003c, so the request carries 6 MiB")
			Expect(body(annotation.Key{BuildID: buildA, Context: "big"})).To(HaveLen(annotation.MaxBody))
			resp, err := a.Annotate(ctx, jobA1, &api.Annotation{Body: strings.Repeat("x", annotation.MaxBody+1), Context: "bigger"})
			Expect(status(resp, err)).To(Equal(http.StatusUnprocessableEntity))
			resp, err = a.Annotate(ctx, jobA1, &api.Annotation{Body: "y", Context: "big", Append: true})
			Expect(status(resp, err)).To(Equal(http.StatusUnprocessableEntity))
		})

		DescribeTable("refuses a value it doesn't take with 422, and writes nothing",
			func(in api.Annotation) {
				resp, err := client("env-a1", jobA1).Annotate(ctx, jobA1, &in)
				Expect(status(resp, err)).To(Equal(http.StatusUnprocessableEntity))
				Expect(store.Annotations(buildA)).To(BeEmpty())
			},
			Entry("a style", api.Annotation{Body: "x", Style: "danger"}),
			Entry("a priority", api.Annotation{Body: "x", Priority: 11}),
			Entry("a scope", api.Annotation{Body: "x", Scope: "org"}),
			Entry("a context over 100 characters", api.Annotation{Body: "x", Context: strings.Repeat("c", 101)}),
			Entry("no body for an annotation that doesn't exist", api.Annotation{Style: "info"}),
		)

		It("answers a body that isn't JSON with 400", func() {
			token, err := svc.IssueJob(ctx, "env-a1", jobA1)
			Expect(err).NotTo(HaveOccurred())
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://edge.invalid"+edge.Base+"/jobs/job%2Ea2/annotations", strings.NewReader("{"))
			Expect(err).NotTo(HaveOccurred())
			req.Header.Set("Content-Type", "application/json")
			resp, err := edgetest.Transport(router, token).RoundTrip(req)
			Expect(err).NotTo(HaveOccurred())
			Expect(resp.Body.Close()).To(Succeed())
			Expect(resp.StatusCode).To(Equal(http.StatusBadRequest))
		})
	})

	Describe("annotations.remove", Label(testsupport.Op("annotations.remove")), func() {
		It("removes an annotation, and answers 204 again for one already gone (Q-011-08)", func() {
			a := client("env-a1", jobA1)
			_, err := a.Annotate(ctx, jobA1, &api.Annotation{Body: "x", Context: "c.1/x"})
			Expect(err).NotTo(HaveOccurred())
			for range 2 {
				resp, err := a.AnnotationRemove(ctx, jobA1, "c.1/x", "build")
				Expect(err).NotTo(HaveOccurred())
				Expect(resp.StatusCode).To(Equal(http.StatusNoContent))
			}
			Expect(store.Annotations(buildA)).To(BeEmpty())
		})

		It("takes an empty scope as build, and keeps a job annotation of the same context apart", func() {
			a := client("env-a1", jobA1)
			_, err := a.Annotate(ctx, jobA1, &api.Annotation{Body: "build", Context: "c1", Scope: "build"})
			Expect(err).NotTo(HaveOccurred())
			_, err = a.Annotate(ctx, jobA1, &api.Annotation{Body: "job", Context: "c1", Scope: "job"})
			Expect(err).NotTo(HaveOccurred())
			_, err = a.AnnotationRemove(ctx, jobA1, "c1", "job")
			Expect(err).NotTo(HaveOccurred())
			Expect(body(annotation.Key{BuildID: buildA, Context: "c1"})).To(Equal("build"))
			_, err = a.AnnotationRemove(ctx, jobA1, "c1", "")
			Expect(err).NotTo(HaveOccurred())
			Expect(store.Annotations(buildA)).To(BeEmpty())
		})

		It("refuses a scope it doesn't take with 422", func() {
			resp, err := client("env-a1", jobA1).AnnotationRemove(ctx, jobA1, "c1", "org")
			Expect(status(resp, err)).To(Equal(http.StatusUnprocessableEntity))
		})
	})

	Describe("negative authorization", Label(testsupport.Req(25), testsupport.Op("annotations.create"), testsupport.Op("annotations.remove")), func() {
		It("answers 403 to a job of build A annotating build B, and build B has no annotation", func() {
			a := client("env-a1", jobA1)
			for _, scope := range []string{"build", "job"} {
				resp, err := a.Annotate(ctx, jobB1, &api.Annotation{Body: "x", Context: "c1", Scope: scope})
				Expect(status(resp, err)).To(Equal(http.StatusForbidden))
			}
			Expect(store.Annotations(buildB)).To(BeEmpty())
		})

		It("answers 403 to a remove of build B's annotation, which remains", func() {
			_, err := client("env-b1", jobB1).Annotate(ctx, jobB1, &api.Annotation{Body: "B", Context: "c1"})
			Expect(err).NotTo(HaveOccurred())
			resp, err := client("env-a1", jobA1).AnnotationRemove(ctx, jobB1, "c1", "build")
			Expect(status(resp, err)).To(Equal(http.StatusForbidden))
			Expect(body(annotation.Key{BuildID: buildB, Context: "c1"})).To(Equal("B"))
		})

		It("annotates its build through another job of it, but answers 403 to that job's job scope and to an unknown job", func() {
			a := client("env-a1", jobA1)
			_, err := a.Annotate(ctx, jobA2, &api.Annotation{Body: "x", Context: "c1"})
			Expect(err).NotTo(HaveOccurred())
			resp, err := a.Annotate(ctx, jobA2, &api.Annotation{Body: "x", Context: "c1", Scope: "job"})
			Expect(status(resp, err)).To(Equal(http.StatusForbidden))
			resp, err = a.Annotate(ctx, "no-such-job", &api.Annotation{Body: "x"})
			Expect(status(resp, err)).To(Equal(http.StatusForbidden))
		})

		It("serves an agent access token for its environment's job, and refuses an acquisition token with 401", func() {
			token, err := svc.IssueAgent(ctx, "env-a1")
			Expect(err).NotTo(HaveOccurred())
			_, err = agentClient(router, token).Annotate(ctx, jobA1, &api.Annotation{Body: "by agent", Context: "c1"})
			Expect(err).NotTo(HaveOccurred())
			Expect(body(annotation.Key{BuildID: buildA, Context: "c1"})).To(Equal("by agent"))

			acquisition, err := svc.IssueAcquisition(ctx, "env-a1", jobA1, time.Now().Add(time.Hour))
			Expect(err).NotTo(HaveOccurred())
			resp, err := agentClient(router, acquisition).Annotate(ctx, jobA1, &api.Annotation{Body: "x"})
			Expect(status(resp, err)).To(Equal(http.StatusUnauthorized))
		})

		It("answers 401 to a request without a valid token", func() {
			resp, err := agentClient(router, "bkaj_nope").AnnotationRemove(ctx, jobA1, "c1", "build")
			Expect(status(resp, err)).To(Equal(http.StatusUnauthorized))
		})
	})
})
