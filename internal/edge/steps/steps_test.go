package steps_test

import (
	"context"
	"errors"
	"net/http"
	"path/filepath"
	"strings"
	"sync"

	"github.com/buildkite/agent/v4/api"
	"github.com/buildkite/agent/v4/logger"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/log"

	"github.com/steading-ai/thresh/internal/creds"
	"github.com/steading-ai/thresh/internal/creds/credstest"
	"github.com/steading-ai/thresh/internal/creds/keys"
	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/domain/step"
	"github.com/steading-ai/thresh/internal/domain/step/steptest"
	"github.com/steading-ai/thresh/internal/edge"
	"github.com/steading-ai/thresh/internal/edge/edgetest"
	edgesteps "github.com/steading-ai/thresh/internal/edge/steps"
	"github.com/steading-ai/thresh/internal/pipeline"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// canceler records the cancellations the handlers ask for.
type canceler struct {
	mu     sync.Mutex
	steps  []string
	builds []string
	actors []string
}

func (c *canceler) CancelStep(_ context.Context, buildID, stepID string, by build.Cancel) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.steps = append(c.steps, buildID+"/"+stepID)
	c.actors = append(c.actors, by.Actor)
	return nil
}

func (c *canceler) CancelBuild(_ context.Context, buildID string, by build.Cancel, _ build.Receipt[state.BuildState]) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.builds = append(c.builds, buildID)
	c.actors = append(c.actors, by.Actor)
	return nil
}

// The IDs carry `.` and `/`, which the agent escapes as Rails does, so
// every spec also proves the router decodes them.
const (
	jobA   = "job.a/1"
	jobB   = "job.b"
	buildA = "build.A/1"
	buildB = "build.B"
	stepA  = "step.a/1"
	stepB  = "step.b"
)

var _ = Describe("The step operations", Label(testsupport.Unit, testsupport.Req(25)), func() {
	var (
		ctx    context.Context
		store  *steptest.Store
		cancel *canceler
		svc    *creds.Service
		router *edge.Router
	)

	client := func(envID, jobID string) *api.Client {
		GinkgoHelper()
		token, err := svc.IssueJob(ctx, envID, jobID)
		Expect(err).NotTo(HaveOccurred())
		return api.NewClient(logger.Discard, api.Config{
			Endpoint: "http://edge.invalid" + edge.Base + "/", Token: token,
			HTTPClient: &http.Client{Transport: edgetest.Transport(router, token)},
		})
	}
	failure := func(resp *api.Response, err error) (int, string) {
		GinkgoHelper()
		Expect(err).To(HaveOccurred())
		var er *api.ErrorResponse
		Expect(errors.As(err, &er)).To(BeTrue(), err.Error())
		return resp.StatusCode, er.Message
	}

	BeforeEach(func() {
		testsupport.ForbidNetwork()
		ctx = context.Background()
		local, err := keys.OpenLocal(filepath.Join(GinkgoT().TempDir(), "signing.pem"))
		Expect(err).NotTo(HaveOccurred())
		svc = &creds.Service{Records: credstest.NewRecords(), Keys: local, SigningKey: local.ID()}
		store = steptest.NewStore()
		store.AddJob(step.Job{ID: jobA, BuildID: buildA}, "env-a")
		store.AddJob(step.Job{ID: jobB, BuildID: buildB}, "env-b")
		def := pipeline.Step{Kind: pipeline.KindCommand, Key: "build-step", Label: "Build", Command: &pipeline.Command{Command: "make"}}
		store.AddStep(buildA, stepA, def, build.Job{ID: jobA, StepID: stepA, State: state.JobRunning})
		def.Label = "Theirs"
		store.AddStep(buildB, stepB, def, build.Job{ID: jobB, StepID: stepB, State: state.JobRunning})
		cancel = &canceler{}
		router = edge.New(edge.Options{Credentials: svc, Log: log.Discard()})
		edgesteps.Register(router, edgesteps.Options{Steps: &step.Service{Store: store, Receipts: store}, Canceler: cancel, Log: log.Discard()})
	})

	It("answers no message that ends in a suffix the agent retries on", func() {
		for _, m := range edgesteps.Messages {
			for _, s := range []string{"connection refused", "connection reset by peer", "timed out", "no such host", "EOF", "connection lost"} {
				Expect(strings.HasSuffix(m, s)).To(BeFalse(), "%q", m)
			}
		}
	})

	Describe("step.update and step.export", Label(testsupport.Op("step.update"), testsupport.Op("step.export")), func() {
		It("changes a label by key and reads it back, as step update and step get do", func() {
			c := client("env-a", jobA)
			_, err := c.StepUpdate(ctx, "build-step", &api.StepUpdate{IdempotencyUUID: "u1", Attribute: "label", Value: "new"})
			Expect(err).NotTo(HaveOccurred())
			out, _, err := c.StepExport(ctx, "build-step", &api.StepExportRequest{Attribute: "label"})
			Expect(err).NotTo(HaveOccurred())
			Expect(out.Output).To(Equal("new"))
			out, _, err = c.StepExport(ctx, stepA, &api.StepExportRequest{Attribute: "label", Build: buildA, Format: "json"})
			Expect(err).NotTo(HaveOccurred())
			Expect(out.Output).To(Equal(`"new"`))
		})

		It("appends once for the same idempotency_uuid sent twice", func() {
			c := client("env-a", jobA)
			u := &api.StepUpdate{IdempotencyUUID: "u1", Attribute: "label", Value: "!", Append: true}
			for range 2 {
				_, err := c.StepUpdate(ctx, "build-step", u)
				Expect(err).NotTo(HaveOccurred())
			}
			Expect(store.Def(buildA, stepA).Label).To(Equal("Build!"))
		})

		It("answers 422 naming an attribute it doesn't change", func() {
			code, msg := failure(client("env-a", jobA).StepUpdate(ctx, "build-step", &api.StepUpdate{Attribute: "command", Value: "rm"}))
			Expect(code).To(Equal(http.StatusUnprocessableEntity))
			Expect(msg).To(ContainSubstring(`attribute "command"`))
		})

		It("answers 422 naming an attribute it doesn't read", func() {
			out, resp, err := client("env-a", jobA).StepExport(ctx, "build-step", &api.StepExportRequest{Attribute: "nope"})
			Expect(out).To(BeNil())
			code, msg := failure(resp, err)
			Expect(code).To(Equal(http.StatusUnprocessableEntity))
			Expect(msg).To(ContainSubstring(`attribute "nope"`))
		})
	})

	It("reaches the build of the job an agent access token's environment holds, and no other", Label(testsupport.Op("step.update"), testsupport.Op("step.export")), func() {
		token, err := svc.IssueAgent(ctx, "env-a")
		Expect(err).NotTo(HaveOccurred())
		c := api.NewClient(logger.Discard, api.Config{
			Endpoint: "http://edge.invalid" + edge.Base + "/", Token: token,
			HTTPClient: &http.Client{Transport: edgetest.Transport(router, token)},
		})
		_, err = c.StepUpdate(ctx, "build-step", &api.StepUpdate{Attribute: "label", Value: "by agent"})
		Expect(err).NotTo(HaveOccurred())
		Expect(store.Def(buildA, stepA).Label).To(Equal("by agent"))
		code, _ := failure(c.StepUpdate(ctx, stepB, &api.StepUpdate{Attribute: "label", Value: "pwned"}))
		Expect(code).To(Equal(http.StatusForbidden))
		Expect(store.Def(buildB, stepB).Label).To(Equal("Theirs"))
	})

	Describe("negative authorization (R25)", Label(testsupport.Op("step.update"), testsupport.Op("step.export"), testsupport.Op("step.cancel"), testsupport.Op("build.cancel")), func() {
		It("answers 403 for another build's step and build, alike whether they exist, and changes nothing", func() {
			c := client("env-a", jobA)
			for _, ref := range []struct{ id, build string }{{stepB, ""}, {"build-step", buildB}, {"missing", ""}} {
				code, _ := failure(c.StepUpdate(ctx, ref.id, &api.StepUpdate{Build: ref.build, Attribute: "label", Value: "pwned"}))
				Expect(code).To(Equal(http.StatusForbidden), "%+v", ref)
				_, resp, err := c.StepExport(ctx, ref.id, &api.StepExportRequest{Build: ref.build, Attribute: "label"})
				code, _ = failure(resp, err)
				Expect(code).To(Equal(http.StatusForbidden), "%+v", ref)
				_, resp, err = c.StepCancel(ctx, ref.id, &api.StepCancel{Build: ref.build})
				code, _ = failure(resp, err)
				Expect(code).To(Equal(http.StatusForbidden), "%+v", ref)
			}
			for _, id := range []string{buildB, "build.missing"} {
				_, resp, err := c.CancelBuild(ctx, id)
				code, _ := failure(resp, err)
				Expect(code).To(Equal(http.StatusForbidden), id)
			}
			Expect(store.Def(buildB, stepB).Label).To(Equal("Theirs"))
			Expect(cancel.steps).To(BeEmpty())
			Expect(cancel.builds).To(BeEmpty())
		})
	})

	Describe("step.cancel and build.cancel", Label(testsupport.Op("step.cancel"), testsupport.Op("build.cancel")), func() {
		It("cancels the caller's step and build, answering their IDs", func() {
			c := client("env-a", jobA)
			out, _, err := c.StepCancel(ctx, "build-step", &api.StepCancel{Force: true, ForceGracePeriodSeconds: 5})
			Expect(err).NotTo(HaveOccurred())
			Expect(out.UUID).To(Equal(stepA))
			b, _, err := c.CancelBuild(ctx, buildA)
			Expect(err).NotTo(HaveOccurred())
			Expect(b.UUID).To(Equal(buildA))
			Expect(cancel.steps).To(Equal([]string{buildA + "/" + stepA}))
			Expect(cancel.builds).To(Equal([]string{buildA}))
			Expect(cancel.actors).To(Equal([]string{"job " + jobA, "job " + jobA}))
		})
	})
})
