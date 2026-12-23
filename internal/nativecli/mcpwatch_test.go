package nativecli

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/protobuf/types/known/timestamppb"

	threshv1 "github.com/steading-ai/thresh/gen/thresh/v1"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("the watch_log MCP tool", Label(testsupport.Unit, testsupport.Req(29)), func() {
	// complete answers whether the log is complete, and probed records
	// the cursors it was asked from.
	var (
		complete bool
		probed   []string
	)
	BeforeEach(func() { complete, probed = false, nil })

	// called runs watchWaiting with args over a handler that answers
	// result, reading the job as job, and returns the wrapped result's
	// structured content and how many times the job was read.
	called := func(ctx context.Context, args string, result string, job *threshv1.Job, jobErr error) (map[string]any, int) {
		GinkgoHelper()
		next := func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: result}}, StructuredContent: json.RawMessage(result)}, nil
		}
		reads := 0
		jobs := func(_ context.Context, req *threshv1.GetJobRequest) (*threshv1.GetJobResponse, error) {
			reads++
			Expect(req.GetJobId()).To(Equal("j1"))
			return &threshv1.GetJobResponse{Job: job}, jobErr
		}
		ended := func(_ context.Context, jobID, after string) bool {
			Expect(jobID).To(Equal("j1"))
			probed = append(probed, after)
			return complete
		}
		res, err := watchWaiting(next, jobs, ended)(ctx, &mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{Name: watchTool, Arguments: json.RawMessage(args)}})
		Expect(err).NotTo(HaveOccurred())
		var got map[string]any
		Expect(json.Unmarshal(res.StructuredContent.(json.RawMessage), &got)).To(Succeed())
		var text map[string]any
		Expect(json.Unmarshal([]byte(res.Content[0].(*mcp.TextContent).Text), &text)).To(Succeed())
		Expect(text).To(Equal(got), "the text content and the structured content agree")
		return got, reads
	}
	provisioning := &threshv1.Job{State: threshv1.JobState_JOB_STATE_PROVISIONING}

	It("says the job hasn't started, in its state, when it collects no log bytes, keeping the call's after as the cursor", func(ctx SpecContext) {
		got, _ := called(ctx, `{"job_id":"j1","after":"c0"}`, `{"messages":[],"cursor":""}`, provisioning, nil)
		Expect(got).To(HaveKeyWithValue("cursor", "c0"))
		Expect(got).To(HaveKeyWithValue("waiting", "job j1 is provisioning and hasn't started; call watch_log again with after set to cursor"))
	})

	It("counts a heartbeat, with no content, as no log bytes", func(ctx SpecContext) {
		got, _ := called(ctx, `{"job_id":"j1"}`, `{"messages":[{"cursor":"c1"}],"cursor":"c1"}`,
			&threshv1.Job{State: threshv1.JobState_JOB_STATE_RUNNABLE, WaitReason: "waiting for capacity"}, nil)
		Expect(got).To(HaveKeyWithValue("cursor", "c1"))
		Expect(got["waiting"]).To(ContainSubstring("job j1 is runnable (waiting for capacity) and hasn't started"))
	})

	finished := &threshv1.Job{State: threshv1.JobState_JOB_STATE_FINISHED, StartedAt: timestamppb.Now(), FinishedAt: timestamppb.Now()}

	It("says a job that has ended has no more log to send once its log is complete from the cursor", func(ctx SpecContext) {
		complete = true
		got, _ := called(ctx, `{"job_id":"j1","after":"c9"}`, `{"messages":[],"cursor":""}`, finished, nil)
		Expect(got).To(HaveKeyWithValue("waiting", "job j1 is finished; its log has no more to send"))
		Expect(probed).To(Equal([]string{"c9"}))
	})

	It("says a job that has ended may still get log bytes while its log isn't complete, as while late chunks settle", func(ctx SpecContext) {
		got, _ := called(ctx, `{"job_id":"j1","after":"c9"}`, `{"messages":[{"cursor":"c10"}],"cursor":"c10"}`, finished, nil)
		Expect(got).To(HaveKeyWithValue("waiting", "job j1 is finished, and its log may still get bytes; call watch_log again with after set to cursor"))
		Expect(got).To(HaveKeyWithValue("cursor", "c10"))
		Expect(probed).To(Equal([]string{"c10"}), "the log is probed from the result's cursor")
	})

	It("doesn't probe the log of a job that hasn't ended", func(ctx SpecContext) {
		called(ctx, `{"job_id":"j1"}`, `{"messages":[],"cursor":""}`, provisioning, nil)
		Expect(probed).To(BeEmpty())
	})

	It("takes a log as complete only when WatchLog ends within the probe having sent no bytes", func(ctx SpecContext) {
		probe := func(st *fakeStream, err error) bool {
			var after string
			ok := probeComplete(func(ctx context.Context, req *threshv1.WatchLogRequest) (logStream, error) {
				after = req.GetAfter()
				if err != nil {
					return nil, err
				}
				st.ctx = ctx
				return st, nil
			})(ctx, "j1", "c9")
			Expect(after).To(Equal("c9"))
			return ok
		}
		Expect(probe(&fakeStream{}, nil)).To(BeTrue(), "an ended stream")
		Expect(probe(&fakeStream{msgs: []*threshv1.WatchLogResponse{{Cursor: "c10"}}}, nil)).To(BeTrue(), "a heartbeat, then the end")
		Expect(probe(&fakeStream{msgs: []*threshv1.WatchLogResponse{{Cursor: "c10", Content: []byte("x")}}}, nil)).To(BeFalse(), "a late byte")
		Expect(probe(&fakeStream{err: errors.New("unavailable")}, nil)).To(BeFalse(), "a broken stream")
		Expect(probe(nil, errors.New("unavailable"))).To(BeFalse(), "a refused call")
		Expect(probe(&fakeStream{block: true, blocking: make(chan struct{})}, nil)).To(BeFalse(), "a stream still open when the probe ends")
	}, SpecTimeout(2*completeProbe))

	It("adds nothing, and doesn't read the job, when log bytes arrive", func(ctx SpecContext) {
		const result = `{"messages":[{"cursor":"c1"},{"cursor":"c2","content":"aGkK"}],"cursor":"c2"}`
		got, reads := called(ctx, `{"job_id":"j1"}`, result, provisioning, nil)
		var want map[string]any
		Expect(json.Unmarshal([]byte(result), &want)).To(Succeed())
		Expect(got).To(Equal(want))
		Expect(reads).To(BeZero())
	})

	It("returns the result as it is when it can't read the job", func(ctx SpecContext) {
		got, _ := called(ctx, `{"job_id":"j1"}`, `{"messages":[],"cursor":""}`, nil, errors.New("unavailable"))
		Expect(got).To(Equal(map[string]any{"messages": []any{}, "cursor": ""}))
	})

	It("passes a failed call through as it is", func(ctx SpecContext) {
		failed := &mcp.CallToolResult{IsError: true, Content: []mcp.Content{&mcp.TextContent{Text: `{"reason":"NOT_FOUND"}`}}}
		next := func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) { return failed, nil }
		jobs := func(context.Context, *threshv1.GetJobRequest) (*threshv1.GetJobResponse, error) {
			Fail("a failed call doesn't read the job")
			return nil, nil
		}
		res, err := watchWaiting(next, jobs, func(context.Context, string, string) bool { return false })(ctx, &mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{Name: watchTool, Arguments: json.RawMessage(`{"job_id":"j1"}`)}})
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(BeIdenticalTo(failed))
	})

	It("is described as returning within seconds without bytes, to be called again with the cursor", func() {
		s, err := Server(&Connection{env: func(string) string { return "" }}, "", nil)
		Expect(err).NotTo(HaveOccurred())
		var described struct {
			Tools []struct {
				Name         string          `json:"name"`
				Description  string          `json:"description"`
				OutputSchema json.RawMessage `json:"outputSchema"`
			} `json:"tools"`
		}
		Expect(json.Unmarshal(s.Describe(), &described)).To(Succeed())
		var found bool
		for _, t := range described.Tools {
			if t.Name != watchTool {
				continue
			}
			found = true
			Expect(t.Description).To(ContainSubstring("within a few seconds"))
			Expect(t.Description).To(ContainSubstring("cursor"))
			Expect(string(t.OutputSchema)).To(ContainSubstring(`"waiting"`))
		}
		Expect(found).To(BeTrue(), "the server offers watch_log")
	})
})
