package observe_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"strings"
	"time"

	"connectrpc.com/connect/v2"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/idempotency"
	"github.com/steading-ai/workshop/log"
	"google.golang.org/protobuf/proto"

	threshv1 "github.com/steading-ai/thresh/gen/thresh/v1"
	"github.com/steading-ai/thresh/gen/thresh/v1/threshv1connect"
	"github.com/steading-ai/thresh/internal/api"
	apiobserve "github.com/steading-ai/thresh/internal/api/observe"
	"github.com/steading-ai/thresh/internal/creds/apitoken"
	"github.com/steading-ai/thresh/internal/creds/apitoken/apitokentest"
	"github.com/steading-ai/thresh/internal/domain/annotation"
	"github.com/steading-ai/thresh/internal/domain/annotation/annotationtest"
	"github.com/steading-ai/thresh/internal/domain/artifact"
	"github.com/steading-ai/thresh/internal/domain/event"
	"github.com/steading-ai/thresh/internal/domain/observe"
	"github.com/steading-ai/thresh/internal/domain/observe/observetest"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var t0 = time.Date(2026, 12, 4, 8, 0, 0, 0, time.UTC)

// world is the native API server over in-memory stores, holding
// pipelines web (P1) and api (P2), each with a running build and job:
// B1 and J1 of web, B2 and J2 of api.
type world struct {
	tokens    *apitoken.Service
	store     *observetest.Store
	logs      *observetest.Logs
	events    *observetest.Events
	artifacts *observetest.Artifacts
	notes     *annotation.Service
	handlers  *apiobserve.Handlers
	server    *connect.Server
}

func newWorld() *world {
	w := &world{store: observetest.NewStore(), logs: observetest.NewLogs(), events: observetest.NewEvents(), artifacts: &observetest.Artifacts{}}
	notes := annotationtest.NewStore()
	w.notes = &annotation.Service{Store: notes}
	n := 0
	w.tokens = &apitoken.Service{
		Store: &apitokentest.Memory{},
		NewID: func() string { n++; return fmt.Sprintf("%026d", n) },
		Now:   func() time.Time { return t0 },
	}
	w.store.Pipelines["P1"] = observe.Pipeline{ID: "P1", Slug: "web"}
	w.store.Pipelines["P2"] = observe.Pipeline{ID: "P2", Slug: "api"}
	for i, p := range []string{"P1", "P2"} {
		b, j := fmt.Sprintf("B%d", i+1), fmt.Sprintf("J%d", i+1)
		w.store.Builds[b] = observe.Build{ID: b, PipelineID: p, Number: 1, State: state.BuildRunning, CreatedAt: t0}
		w.store.SetJob(observe.Job{ID: j, BuildID: b, PipelineID: p, Type: "command", State: state.JobRunning, StartedAt: t0})
		notes.AddJob(annotation.Job{ID: j, BuildID: b}, "")
		w.artifacts.As = append(w.artifacts.As, artifact.Artifact{
			ID: "A" + b, BuildID: b, JobID: j, Path: "out.txt", State: artifact.Finished, Key: "k" + b,
		})
	}
	w.handlers = &apiobserve.Handlers{
		Service: &observe.Service{
			Store: w.store, Logs: w.logs, Events: w.events, Artifacts: w.artifacts, Downloads: w.artifacts, Annotations: w.notes,
			DownloadExpiry: 10 * time.Minute, Settle: time.Nanosecond, Now: time.Now,
		},
		Poll: 5 * time.Millisecond, Heartbeat: 20 * time.Millisecond, MaxStream: time.Minute,
	}
	w.server = api.NewServer(api.Options{
		Tokens: w.tokens, Receipts: noReceipts{}, Observe: w.handlers,
		Logger: log.Open(log.Options{Writer: io.Discard, Format: log.JSON}),
	})
	return w
}

// bearer issues a read token restricted to pipelines, or to none.
func (w *world) bearer(ctx context.Context, pipelines ...string) string {
	GinkgoHelper()
	_, b, err := w.tokens.Issue(ctx, apitoken.Token{Scope: apitoken.Read, Description: "a spec", Pipelines: pipelines}, nil)
	Expect(err).NotTo(HaveOccurred())
	return "Bearer " + b
}

// call calls procedure with req and returns what it sent.
func (w *world) call(ctx context.Context, procedure, bearer string, req proto.Message) ([]any, error) {
	info := &connect.CallInfo{}
	info.RequestHeader().Set("Authorization", bearer)
	s := &stream{req: req}
	err := w.server.Call(ctx, procedure, info, s)
	return s.sent, err
}

var _ = Describe("Reading builds through the native API", func() {
	var w *world
	BeforeEach(func() {
		testsupport.ForbidNetwork()
		w = newWorld()
	})

	It("answers a token restricted to one pipeline with not_found for every other, as for nothing", Label(testsupport.Unit, testsupport.Req(31)), func(ctx SpecContext) {
		Expect(w.events.Record(ctx, event.Event{PipelineID: "P1", BuildID: "B1", Kind: event.KindBuild, SubjectID: "B1", State: "running", Version: 1, OccurredAt: t0})).To(Succeed())
		Expect(w.events.Record(ctx, event.Event{PipelineID: "P2", BuildID: "B2", Kind: event.KindBuild, SubjectID: "B2", State: "running", Version: 1, OccurredAt: t0})).To(Succeed())
		w.handlers.MaxStream = 10 * time.Millisecond
		web, unrestricted := w.bearer(ctx, "web"), w.bearer(ctx)
		// Each request names a resource of web (n=1), of api (n=2) and of
		// nothing (n=9).
		requests := map[string]func(n int) proto.Message{
			threshv1connect.LogServiceGetLogProcedure: func(n int) proto.Message {
				return &threshv1.GetLogRequest{JobId: fmt.Sprintf("J%d", n)}
			},
			threshv1connect.LogServiceWatchLogProcedure: func(n int) proto.Message {
				return &threshv1.WatchLogRequest{JobId: fmt.Sprintf("J%d", n)}
			},
			threshv1connect.EventServiceWatchEventsProcedure: func(n int) proto.Message {
				return &threshv1.WatchEventsRequest{BuildId: fmt.Sprintf("B%d", n)}
			},
			threshv1connect.EventServiceWatchEventsProcedure + " by slug": func(n int) proto.Message {
				return &threshv1.WatchEventsRequest{PipelineSlug: map[int]string{1: "web", 2: "api", 9: "nope"}[n]}
			},
			threshv1connect.ArtifactServiceListArtifactsProcedure: func(n int) proto.Message {
				return &threshv1.ListArtifactsRequest{BuildId: fmt.Sprintf("B%d", n)}
			},
			threshv1connect.ReportServiceListAnnotationsProcedure: func(n int) proto.Message {
				return &threshv1.ListAnnotationsRequest{BuildId: fmt.Sprintf("B%d", n)}
			},
			threshv1connect.ArtifactServiceGetArtifactDownloadUrlProcedure: func(n int) proto.Message {
				return &threshv1.GetArtifactDownloadUrlRequest{BuildId: fmt.Sprintf("B%d", n), ArtifactId: fmt.Sprintf("AB%d", n)}
			},
		}
		requests[threshv1connect.EventServiceWatchEventsProcedure+" with another pipeline's cursor"] = func(n int) proto.Message {
			// A cursor of api's log, which a watch of api's build gave out.
			return &threshv1.WatchEventsRequest{BuildId: fmt.Sprintf("B%d", n), After: event.Encode("P2", 1)}
		}
		Expect(requests).To(HaveLen(8))
		for name, req := range requests {
			procedure, _, _ := strings.Cut(name, " ")
			_, err := w.call(ctx, procedure, web, req(1))
			if strings.HasSuffix(name, "cursor") {
				Expect(connect.CodeOf(err)).To(Equal(connect.CodeInvalidArgument), "%s: a cursor of api's log reads nothing of it: %v", name, err)
			} else {
				Expect(err).NotTo(HaveOccurred(), "%s of web with a web token", name)
				_, err = w.call(ctx, procedure, unrestricted, req(2))
				Expect(err).NotTo(HaveOccurred(), "%s of api with an unrestricted token", name)
			}
			for _, n := range []int{2, 9} {
				_, err := w.call(ctx, procedure, web, req(n))
				Expect(connect.CodeOf(err)).To(Equal(connect.CodeNotFound), "%s of %d with a web token: %v", name, n, err)
			}
		}
	})

	It("tails a thousand-line log in order to its end, and resumes from any message's cursor", Label(testsupport.Unit, testsupport.Req(33)), func(ctx SpecContext) {
		var want bytes.Buffer
		for i := range 1000 {
			fmt.Fprintf(&want, "line %04d\n", i)
		}
		all := want.Bytes()
		quarter, half := len(all)/4, len(all)/2
		watch := func(after string, maxStream time.Duration) []any {
			GinkgoHelper()
			w.handlers.MaxStream = maxStream
			sent, err := w.call(ctx, threshv1connect.LogServiceWatchLogProcedure, w.bearer(ctx), &threshv1.WatchLogRequest{JobId: "J1", After: after})
			Expect(err).NotTo(HaveOccurred(), "a stream ends OK, out of time or at the log's end")
			return sent
		}
		lastCursor := func(sent []any) string {
			GinkgoHelper()
			Expect(sent).NotTo(BeEmpty(), "a stream that runs out of time ends with its cursor")
			return sent[len(sent)-1].(*threshv1.WatchLogResponse).GetCursor()
		}

		By("holding before a hole: the second half arrives first")
		w.logs.Write("J1", uint64(half), all[half:])
		sent := watch("", 20*time.Millisecond)
		Expect(content(sent)).To(BeEmpty())

		By("sending up to the hole once the first quarter arrives")
		w.logs.Write("J1", 0, all[:quarter])
		sent = watch("", 20*time.Millisecond)
		Expect(content(sent)).To(Equal(string(all[:quarter])))
		mid := lastCursor(sent)

		By("resuming from that cursor once the hole fills, to the end of the finished job's log")
		w.logs.Write("J1", uint64(quarter), all[quarter:half])
		j := w.store.Jobs["J1"]
		j.State, j.FinishReceivedAt = state.JobFinished, time.Now()
		w.store.SetJob(j)
		rest := watch(mid, time.Minute)
		Expect(content(rest)).To(Equal(string(all[quarter:])))
		Expect(rest[0].(*threshv1.WatchLogResponse).GetOffset()).To(BeNumerically("==", quarter))
		Expect(content(watch("", time.Minute))).To(Equal(want.String()))
	})

	It("ends a quiet event watch with its cursor at the stream's limit, beating meanwhile", Label(testsupport.Unit, testsupport.Req(33)), func(ctx SpecContext) {
		Expect(w.events.Record(ctx, event.Event{PipelineID: "P1", BuildID: "B1", Kind: event.KindJob, SubjectID: "J1", State: "running", Version: 2, OccurredAt: t0})).To(Succeed())
		w.handlers.MaxStream = 100 * time.Millisecond
		start := time.Now()
		sent, err := w.call(ctx, threshv1connect.EventServiceWatchEventsProcedure, w.bearer(ctx), &threshv1.WatchEventsRequest{BuildId: "B1"})
		Expect(err).NotTo(HaveOccurred())
		Expect(time.Since(start)).To(BeNumerically("<", time.Second))
		Expect(len(sent)).To(BeNumerically(">=", 3), "the event, heartbeats and the last cursor")
		first := sent[0].(*threshv1.WatchEventsResponse)
		Expect(first.GetEvent().GetJob().GetJobId()).To(Equal("J1"))
		Expect(first.GetEvent().GetJob().GetState()).To(Equal(threshv1.JobState_JOB_STATE_RUNNING))
		Expect(first.GetEvent().GetJob().GetType()).To(Equal(threshv1.JobType_JOB_TYPE_COMMAND))
		last := sent[len(sent)-1].(*threshv1.WatchEventsResponse)
		Expect(last.GetEvent()).To(BeNil())
		Expect(last.GetCursor()).To(Equal(first.GetCursor()), "nothing happened since")

		Expect(w.events.Record(ctx, event.Event{PipelineID: "P1", BuildID: "B1", Kind: event.KindBuild, SubjectID: "B1", State: "passed", Version: 3, OccurredAt: t0.Add(time.Minute)})).To(Succeed())
		sent, err = w.call(ctx, threshv1connect.EventServiceWatchEventsProcedure, w.bearer(ctx), &threshv1.WatchEventsRequest{BuildId: "B1", After: last.GetCursor()})
		Expect(err).NotTo(HaveOccurred())
		b := sent[0].(*threshv1.WatchEventsResponse).GetEvent().GetBuild()
		Expect(b.GetState()).To(Equal(threshv1.BuildState_BUILD_STATE_PASSED))
		Expect(b.GetPipelineSlug()).To(Equal("web"))
		Expect(b.GetFinishedAt().AsTime()).To(Equal(t0.Add(time.Minute)))

		w.events.Store.Expire("P1", 2)
		_, err = w.call(ctx, threshv1connect.EventServiceWatchEventsProcedure, w.bearer(ctx), &threshv1.WatchEventsRequest{BuildId: "B1", After: event.Encode("P1", 1)})
		Expect(connect.CodeOf(err)).To(Equal(connect.CodeOutOfRange), "%v", err)
		_, err = w.call(ctx, threshv1connect.EventServiceWatchEventsProcedure, w.bearer(ctx), &threshv1.WatchEventsRequest{})
		Expect(connect.CodeOf(err)).To(Equal(connect.CodeInvalidArgument))
	})

	It("ends a watch at its limit while it reads another build's events, sending nothing else", Label(testsupport.Unit, testsupport.Req(33)), func(ctx SpecContext) {
		w.store.Builds["B9"] = observe.Build{ID: "B9", PipelineID: "P1", State: state.BuildRunning}
		for v := range 250 {
			Expect(w.events.Record(ctx, event.Event{PipelineID: "P1", BuildID: "B9", Kind: event.KindBuild, SubjectID: "B9", State: "running", Version: state.Version(v + 1), OccurredAt: t0})).To(Succeed())
		}
		// Each reading of the clock is a minute after the last, so the
		// stream's time is up after its first read.
		now := t0
		w.handlers.Now = func() time.Time { now = now.Add(time.Minute); return now }
		w.handlers.MaxStream = time.Minute
		sent, err := w.call(ctx, threshv1connect.EventServiceWatchEventsProcedure, w.bearer(ctx), &threshv1.WatchEventsRequest{BuildId: "B1"})
		Expect(err).NotTo(HaveOccurred())
		Expect(sent).To(HaveLen(1), "only the cursor it ends with")
		last := sent[0].(*threshv1.WatchEventsResponse)
		Expect(last.GetEvent()).To(BeNil())
		Expect(last.GetCursor()).To(Equal(event.Encode("P1", 100)), "past the one page it read")
	})

	It("bounds a log read, and pages artifacts", Label(testsupport.Unit, testsupport.Req(32)), func(ctx SpecContext) {
		w.logs.Write("J1", 0, bytes.Repeat([]byte("x"), 3<<20))
		resp, err := w.call(ctx, threshv1connect.LogServiceGetLogProcedure, w.bearer(ctx), &threshv1.GetLogRequest{JobId: "J1", MaxBytes: 8 << 20})
		Expect(err).NotTo(HaveOccurred())
		got := resp[0].(*threshv1.GetLogResponse)
		Expect(got.GetContent()).To(HaveLen(apiobserve.MaxLogBytes))
		Expect(got.GetNextOffset()).To(BeNumerically("==", apiobserve.MaxLogBytes))
		Expect(got.GetComplete()).To(BeFalse())

		w.logs.Write("J2", 0, []byte("abc"))
		w.logs.Write("J2", 7, []byte("hij"))
		resp, err = w.call(ctx, threshv1connect.LogServiceGetLogProcedure, w.bearer(ctx), &threshv1.GetLogRequest{JobId: "J2"})
		Expect(err).NotTo(HaveOccurred())
		gapped := resp[0].(*threshv1.GetLogResponse)
		Expect(gapped.GetContent()).To(Equal([]byte("abchij")), "the bytes on either side of a missing chunk")
		Expect(gapped.GetGaps()).To(HaveExactElements(And(HaveField("Offset", int64(3)), HaveField("Size", int64(4)))))
		Expect(gapped.GetNextOffset()).To(BeNumerically("==", 10))

		w.artifacts.As = append(w.artifacts.As,
			artifact.Artifact{ID: "X", BuildID: "B1", JobID: "J1", Path: "a.txt", State: artifact.New})
		var ids []string
		token := ""
		for range 5 {
			resp, err := w.call(ctx, threshv1connect.ArtifactServiceListArtifactsProcedure, w.bearer(ctx), &threshv1.ListArtifactsRequest{BuildId: "B1", PageSize: 1, PageToken: token})
			Expect(err).NotTo(HaveOccurred())
			page := resp[0].(*threshv1.ListArtifactsResponse)
			for _, a := range page.GetArtifacts() {
				ids = append(ids, a.GetArtifactId())
			}
			if token = page.GetNextPageToken(); token == "" {
				break
			}
		}
		Expect(ids).To(Equal([]string{"X", "AB1"}))
		_, err = w.call(ctx, threshv1connect.ArtifactServiceGetArtifactDownloadUrlProcedure, w.bearer(ctx), &threshv1.GetArtifactDownloadUrlRequest{BuildId: "B1", ArtifactId: "X"})
		Expect(connect.CodeOf(err)).To(Equal(connect.CodeFailedPrecondition))
	})
})

var _ = Describe("Listing a build's annotations through the native API", Label(testsupport.Unit, testsupport.Req(31)), func() {
	var w *world
	BeforeEach(func() {
		testsupport.ForbidNetwork()
		w = newWorld()
	})

	It("lists them highest priority first, a page at a time, and keeps only a job's job-scoped ones when asked", func(ctx SpecContext) {
		j1 := annotation.Caller{JobID: "J1"}
		for _, r := range []annotation.Create{
			{Body: "low", Context: "low", Priority: 1, Style: annotation.StyleInfo},
			{Body: "top", Context: "top", Priority: 9, Style: annotation.StyleError},
			{Body: "mid", Context: "mid", Priority: 5, Scope: annotation.ScopeJob},
		} {
			Expect(w.notes.Create(ctx, j1, "J1", r)).To(Succeed())
		}
		Expect(w.notes.Create(ctx, annotation.Caller{JobID: "J2"}, "J2", annotation.Create{Body: "api's"})).To(Succeed())

		var got []*threshv1.Annotation
		token, pages := "", 0
		for {
			resp, err := w.call(ctx, threshv1connect.ReportServiceListAnnotationsProcedure, w.bearer(ctx, "web"), &threshv1.ListAnnotationsRequest{BuildId: "B1", PageSize: 2, PageToken: token})
			Expect(err).NotTo(HaveOccurred())
			page := resp[0].(*threshv1.ListAnnotationsResponse)
			got = append(got, page.GetAnnotations()...)
			pages++
			if token = page.GetNextPageToken(); token == "" {
				break
			}
		}
		Expect(pages).To(Equal(2))
		Expect(got).To(HaveLen(3))
		Expect(got[0].GetBody()).To(Equal("top"))
		Expect(got[0].GetStyle()).To(Equal(threshv1.AnnotationStyle_ANNOTATION_STYLE_ERROR))
		Expect(got[0].GetPriority()).To(Equal(int32(9)))
		Expect(got[0].GetBuildId()).To(Equal("B1"))
		Expect(got[0].GetJobId()).To(BeEmpty())
		Expect(got[1].GetBody()).To(Equal("mid"))
		Expect(got[1].GetJobId()).To(Equal("J1"))
		Expect(got[1].GetStyle()).To(Equal(threshv1.AnnotationStyle_ANNOTATION_STYLE_UNSPECIFIED))
		Expect(got[2].GetBody()).To(Equal("low"))

		resp, err := w.call(ctx, threshv1connect.ReportServiceListAnnotationsProcedure, w.bearer(ctx), &threshv1.ListAnnotationsRequest{BuildId: "B1", JobId: "J1"})
		Expect(err).NotTo(HaveOccurred())
		Expect(resp[0].(*threshv1.ListAnnotationsResponse).GetAnnotations()).To(HaveExactElements(HaveField("Body", "mid")))

		_, err = w.call(ctx, threshv1connect.ReportServiceListAnnotationsProcedure, w.bearer(ctx), &threshv1.ListAnnotationsRequest{BuildId: "B1", PageToken: "!"})
		Expect(connect.CodeOf(err)).To(Equal(connect.CodeInvalidArgument))
	})

	It("leaves ListJobErrors unimplemented", func(ctx SpecContext) {
		_, err := w.call(ctx, threshv1connect.ReportServiceListJobErrorsProcedure, w.bearer(ctx), &threshv1.ListJobErrorsRequest{BuildId: "B1"})
		Expect(connect.CodeOf(err)).To(Equal(connect.CodeUnimplemented))
	})
})

// content joins the content a WatchLog sent.
func content(sent []any) string {
	var b strings.Builder
	for _, m := range sent {
		b.Write(m.(*threshv1.WatchLogResponse).GetContent())
	}
	return b.String()
}

// stream is a server stream holding one request message.
type stream struct {
	req  proto.Message
	read bool
	sent []any
}

func (s *stream) Receive(msg any) error {
	if s.read {
		return io.EOF
	}
	s.read = true
	dst := msg.(proto.Message)
	proto.Reset(dst)
	if s.req != nil {
		proto.Merge(dst, s.req)
	}
	return nil
}

func (s *stream) SendHeaders() error { return nil }

func (s *stream) Send(msg any) error {
	s.sent = append(s.sent, proto.Clone(msg.(proto.Message)))
	return nil
}

// noReceipts is an idempotency.Store for calls that carry no request_id.
type noReceipts struct{}

func (noReceipts) Lookup(context.Context, idempotency.Key) (idempotency.Receipt, bool, error) {
	return idempotency.Receipt{}, false, nil
}

func (noReceipts) ReceiptWrite(idempotency.Key, [32]byte, []byte, time.Time) (idempotency.Write, error) {
	return nil, nil
}
