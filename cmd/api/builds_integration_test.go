package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/rpcerror"

	threshv1 "github.com/steading-ai/thresh/gen/thresh/v1"
	"github.com/steading-ai/thresh/gen/thresh/v1/threshv1connect"
	"github.com/steading-ai/thresh/internal/creds/apitoken"
	"github.com/steading-ai/thresh/internal/devroute"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/ids"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

// gate is a pipeline whose only job blocks until it is unblocked, so a
// build of it reaches a state without an agent.
const gate = "steps:\n  - block: Release\n    key: release\n    fields:\n      - {text: Version, key: version}\n"

var _ = Describe("BuildService and JobService through the gateway", Ordered, Label(testsupport.Integration, testsupport.Req(30), testsupport.Req(34)), func() {
	var (
		gateway string
		submit  string
		builds  threshv1connect.BuildServiceClient
		jobs    threshv1connect.JobServiceClient
	)

	BeforeAll(func(ctx SpecContext) {
		e := stack.Use(ctx, "api", "reactor")
		for _, kv := range e.Env() {
			k, v, _ := strings.Cut(kv, "=")
			GinkgoT().Setenv(k, v)
		}
		table, err := store.Open(ctx, store.Options{Table: defs.Thresh.Name})
		Expect(err).NotTo(HaveOccurred())
		f, err := config.Load("../../config/dev.yaml")
		Expect(err).NotTo(HaveOccurred())
		Expect((&config.Service{Store: items.Config{Table: table}}).Seed(ctx, f)).To(Succeed())
		tokens := &apitoken.Service{Store: items.APITokens{Table: table}, NewID: func() string { return ids.ULID(time.Now()) }}
		_, submit, err = tokens.Issue(ctx, apitoken.Token{Description: "builds_integration_test.go", Scope: apitoken.Submit}, nil)
		Expect(err).NotTo(HaveOccurred())
		gateway = e.Gateway
		c := connect.NewClient(connecthttp.NewTransport(http.DefaultClient, gateway))
		builds, jobs = threshv1connect.NewBuildServiceClient(c), threshv1connect.NewJobServiceClient(c)
	})

	reason := func(err error) string {
		GinkgoHelper()
		r, ok := rpcerror.Reason(err)
		Expect(ok).To(BeTrue(), "%v", err)
		return r
	}

	as := func(ctx context.Context) context.Context {
		ctx, info := connect.NewClientContext(ctx)
		info.RequestHeader().Set("Authorization", "Bearer "+submit)
		return ctx
	}

	// blocked waits for build's graph to show its block job blocked, and
	// returns the graph.
	blocked := func(ctx SpecContext, build string) *threshv1.GetBuildGraphResponse {
		GinkgoHelper()
		var g *threshv1.GetBuildGraphResponse
		Eventually(ctx, func(gm Gomega) {
			var err error
			g, err = builds.GetBuildGraph(as(ctx), &threshv1.GetBuildGraphRequest{BuildId: build})
			gm.Expect(err).NotTo(HaveOccurred())
			gm.Expect(g.GetJobs()).To(ContainElement(HaveField("State", threshv1.JobState_JOB_STATE_BLOCKED)))
		}).WithTimeout(time.Minute).WithPolling(200 * time.Millisecond).Should(Succeed())
		return g
	}

	It("answers a repeated SubmitBuild, CancelBuild and UnblockJob from their receipts, and refuses a request_id reused for another request", func(ctx SpecContext) {
		rid := ids.ULID(time.Now())
		req := &threshv1.SubmitBuildRequest{PipelineSlug: "hello", Message: "replayed", PipelineYaml: gate, RequestId: rid}
		first, err := builds.SubmitBuild(as(ctx), req)
		Expect(err).NotTo(HaveOccurred())
		again, err := builds.SubmitBuild(as(ctx), req)
		Expect(err).NotTo(HaveOccurred())
		Expect(again.GetBuild()).To(Equal(first.GetBuild()), "one build, answered alike")
		_, err = builds.SubmitBuild(as(ctx), &threshv1.SubmitBuildRequest{PipelineSlug: "hello", Message: "another", PipelineYaml: gate, RequestId: rid})
		Expect(reason(err)).To(Equal("key_reused"), "%v", err)

		By("committing the receipt with a submission that fills its transaction")
		meta := map[string]string{}
		for i := range 93 {
			meta[fmt.Sprint("k", i)] = "v"
		}
		full := &threshv1.SubmitBuildRequest{PipelineSlug: "hello", PipelineYaml: gate, MetaData: meta, RequestId: ids.ULID(time.Now())}
		f1, err := builds.SubmitBuild(as(ctx), full)
		Expect(err).NotTo(HaveOccurred())
		f2, err := builds.SubmitBuild(as(ctx), full)
		Expect(err).NotTo(HaveOccurred())
		Expect(f2.GetBuild()).To(Equal(f1.GetBuild()))
		meta["k93"] = "v"
		_, err = builds.SubmitBuild(as(ctx), &threshv1.SubmitBuildRequest{PipelineSlug: "hello", PipelineYaml: gate, MetaData: meta, RequestId: ids.ULID(time.Now())})
		Expect(reason(err)).To(Equal("pipeline_unsupported"), "%v", err)

		job := blocked(ctx, first.GetBuild().GetBuildId()).GetJobs()[0]
		unblock := &threshv1.UnblockJobRequest{JobId: job.GetJobId(), Fields: map[string]string{"version": "v1"}, RequestId: ids.ULID(time.Now())}
		u1, err := builds.UnblockJob(as(ctx), unblock)
		Expect(err).NotTo(HaveOccurred())
		u2, err := builds.UnblockJob(as(ctx), unblock)
		Expect(err).NotTo(HaveOccurred(), "a repeat answers the first call's outcome, though the job is no longer blocked")
		Expect(u2.GetJob()).To(Equal(u1.GetJob()))
		_, err = builds.UnblockJob(as(ctx), &threshv1.UnblockJobRequest{JobId: job.GetJobId(), Fields: map[string]string{"version": "v1"}})
		Expect(reason(err)).To(Equal("job_not_blocked"), "%v", err)

		other, err := builds.SubmitBuild(as(ctx), &threshv1.SubmitBuildRequest{PipelineSlug: "hello", PipelineYaml: gate})
		Expect(err).NotTo(HaveOccurred())
		blocked(ctx, other.GetBuild().GetBuildId())
		cancel := &threshv1.CancelBuildRequest{BuildId: other.GetBuild().GetBuildId(), RequestId: ids.ULID(time.Now())}
		c1, err := builds.CancelBuild(as(ctx), cancel)
		Expect(err).NotTo(HaveOccurred())
		Expect(c1.GetBuild().GetState()).To(BeElementOf(threshv1.BuildState_BUILD_STATE_CANCELING, threshv1.BuildState_BUILD_STATE_CANCELED))
		c2, err := builds.CancelBuild(as(ctx), cancel)
		Expect(err).NotTo(HaveOccurred())
		Expect(c2.GetBuild()).To(Equal(c1.GetBuild()))

		By("committing the receipt alone for a cancel that changes nothing")
		Eventually(ctx, func(g Gomega) {
			b, err := builds.GetBuild(as(ctx), &threshv1.GetBuildRequest{BuildId: cancel.GetBuildId()})
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(b.GetBuild().GetState()).To(Equal(threshv1.BuildState_BUILD_STATE_CANCELED))
		}).WithTimeout(time.Minute).WithPolling(200 * time.Millisecond).Should(Succeed())
		ended := &threshv1.CancelBuildRequest{BuildId: cancel.GetBuildId(), RequestId: ids.ULID(time.Now())}
		e1, err := builds.CancelBuild(as(ctx), ended)
		Expect(err).NotTo(HaveOccurred())
		Expect(e1.GetBuild().GetState()).To(Equal(threshv1.BuildState_BUILD_STATE_CANCELED))
		e2, err := builds.CancelBuild(as(ctx), ended)
		Expect(err).NotTo(HaveOccurred())
		Expect(e2.GetBuild()).To(Equal(e1.GetBuild()))
	}, SpecTimeout(3*time.Minute))

	It("lists 120 builds of a pipeline newest first in pages of at most 50, every build once", func(ctx SpecContext) {
		branch := "paging-" + ids.ULID(time.Now())
		var want []string
		for range 120 {
			b, err := builds.SubmitBuild(as(ctx), &threshv1.SubmitBuildRequest{PipelineSlug: "release", Branch: branch, PipelineYaml: gate})
			Expect(err).NotTo(HaveOccurred())
			want = append(want, b.GetBuild().GetBuildId())
		}
		slices.Reverse(want)

		Eventually(ctx, func(g Gomega) {
			var (
				got   []string
				token string
			)
			for range 20 {
				page, err := builds.ListBuilds(as(ctx), &threshv1.ListBuildsRequest{PipelineSlug: "release", Branch: branch, PageSize: 50, PageToken: token})
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(len(page.GetBuilds())).To(BeNumerically("<=", 50))
				for _, b := range page.GetBuilds() {
					got = append(got, b.GetBuildId())
				}
				if token = page.GetNextPageToken(); token == "" {
					break
				}
			}
			g.Expect(token).To(BeEmpty())
			g.Expect(got).To(Equal(want))
		}).WithTimeout(time.Minute).WithPolling(time.Second).Should(Succeed())

		page, err := builds.ListBuilds(as(ctx), &threshv1.ListBuildsRequest{PipelineSlug: "release", PageSize: 50})
		Expect(err).NotTo(HaveOccurred())
		Expect(page.GetBuilds()).To(HaveLen(50), "a page without a filter is full")
		Expect(page.GetNextPageToken()).NotTo(BeEmpty())
	}, SpecTimeout(5*time.Minute))

	It("builds the same graph from one pipeline submitted through the development route and the native API", func(ctx SpecContext) {
		yaml := "steps:\n  - label: first\n    command: echo one\n  - wait\n  - block: Release\n    key: release\n  - label: last\n    command: echo two\n"
		body, err := json.Marshal(devroute.SubmitRequest{Pipeline: "hello", YAML: yaml, Message: "dev route"})
		Expect(err).NotTo(HaveOccurred())
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, gateway+devroute.Prefix+"builds", bytes.NewReader(body))
		Expect(err).NotTo(HaveOccurred())
		req.Header.Set("Authorization", "Bearer thresh-dev")
		resp, err := http.DefaultClient.Do(req)
		Expect(err).NotTo(HaveOccurred())
		out, err := io.ReadAll(resp.Body)
		Expect(resp.Body.Close()).To(Succeed())
		Expect(err).NotTo(HaveOccurred())
		Expect(resp.StatusCode).To(Equal(http.StatusCreated), "%s", out)
		var dev devroute.SubmitResponse
		Expect(json.Unmarshal(out, &dev)).To(Succeed())

		native, err := builds.SubmitBuild(as(ctx), &threshv1.SubmitBuildRequest{PipelineSlug: "hello", Message: "native", PipelineYaml: yaml})
		Expect(err).NotTo(HaveOccurred())
		// Their first jobs hold environments that no agent acquires in this
		// stack, which runs no timers to end them, so the builds end here.
		DeferCleanup(func(ctx SpecContext) {
			for _, id := range []string{dev.BuildID, native.GetBuild().GetBuildId()} {
				_, err := builds.CancelBuild(as(ctx), &threshv1.CancelBuildRequest{BuildId: id})
				Expect(err).NotTo(HaveOccurred())
			}
		})

		// shape is a graph by its jobs' labels, which the two builds share,
		// in place of their IDs, which they don't.
		shape := func(build string) ([]string, []string) {
			GinkgoHelper()
			g, err := builds.GetBuildGraph(as(ctx), &threshv1.GetBuildGraphRequest{BuildId: build})
			Expect(err).NotTo(HaveOccurred())
			labels := map[string]string{}
			var js []string
			for _, j := range g.GetJobs() {
				labels[j.GetJobId()] = j.GetLabel()
				js = append(js, j.GetLabel()+" "+j.GetType().String()+" "+j.GetState().String())
			}
			var es []string
			for _, e := range g.GetEdges() {
				es = append(es, labels[e.GetFromJobId()]+"->"+labels[e.GetToJobId()])
			}
			slices.Sort(es)
			return js, es
		}
		Eventually(ctx, func(g Gomega) {
			dj, de := shape(dev.BuildID)
			nj, ne := shape(native.GetBuild().GetBuildId())
			g.Expect(nj).To(Equal(dj))
			g.Expect(ne).To(Equal(de))
			g.Expect(ne).To(ContainElements("first->Release", "Release->last"))
		}).WithTimeout(time.Minute).WithPolling(200 * time.Millisecond).Should(Succeed())

		j, err := jobs.ListJobs(as(ctx), &threshv1.ListJobsRequest{BuildId: dev.BuildID})
		Expect(err).NotTo(HaveOccurred())
		Expect(j.GetJobs()).To(HaveLen(len(dev.JobIDs)), "the native API lists every job the development route created")
	}, SpecTimeout(3*time.Minute))
})
