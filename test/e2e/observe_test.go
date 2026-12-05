package e2e_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	threshv1 "github.com/steading-ai/thresh/gen/thresh/v1"
	"github.com/steading-ai/thresh/gen/thresh/v1/threshv1connect"
	"github.com/steading-ai/thresh/internal/devroute"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// streamMax is how long the stack's Watch procedures stream before they
// end with their cursor.
const streamMax = 5 * time.Second

// observer is a native API client with a read token: unary procedures at
// the gateway's root, streaming ones under its stream mapping.
type observer struct {
	logs, streamLogs threshv1connect.LogServiceClient
	events           threshv1connect.EventServiceClient
	bearer           string
}

func newObserver(ctx SpecContext) *observer {
	GinkgoHelper()
	bearer := strings.TrimSpace(threshDev(ctx, "bootstrap-token", "-scopes", "read", "-description", "observe_test.go"))
	unary := connect.NewClient(connecthttp.NewTransport(http.DefaultClient, s.Endpoints.Gateway))
	stream := connect.NewClient(connecthttp.NewTransport(http.DefaultClient, s.Endpoints.Gateway+"/stream"))
	return &observer{
		logs:       threshv1connect.NewLogServiceClient(unary),
		streamLogs: threshv1connect.NewLogServiceClient(stream),
		events:     threshv1connect.NewEventServiceClient(stream),
		bearer:     bearer,
	}
}

func (o *observer) as(ctx context.Context) context.Context {
	ctx, info := connect.NewClientContext(ctx)
	info.RequestHeader().Set("Authorization", "Bearer "+o.bearer)
	return ctx
}

// submitted submits testdata/file and returns the build's ID without
// waiting for it.
func submitted(ctx SpecContext, file string) string {
	GinkgoHelper()
	return strings.TrimSpace(threshDev(ctx, "submit", filepath.Join("test", "e2e", "testdata", file)))
}

// running waits for the build's job at index to be running and returns
// its ID.
func running(ctx SpecContext, build string, index int) string {
	GinkgoHelper()
	var b devroute.BuildResponse
	Eventually(ctx, func(g Gomega) {
		get(ctx, g, "builds/"+build, &b)
		g.Expect(len(b.Jobs)).To(BeNumerically(">", index))
		g.Expect(b.Jobs[index].State).To(Equal("running"))
	}).WithTimeout(3 * time.Minute).WithPolling(200 * time.Millisecond).Should(Succeed())
	return b.Jobs[index].ID
}

var countLine = regexp.MustCompile(`(?m)^line (\d{4})\r?$`)

var _ = Describe("Following a build through the native API", Label(testsupport.E2E), func() {
	It("tails a running job's log, resumes after a disconnect where it stopped, and ends with the job", Label(testsupport.Req(10), testsupport.Req(33)), func(ctx SpecContext) {
		o := newObserver(ctx)
		job := running(ctx, submitted(ctx, "count.yml"), 0)
		var got strings.Builder
		cursor, next := "", int64(-1)
		// watch reads one stream from cursor, stopping early when stop says
		// so, and reports whether it saw the stream end.
		watch := func(stop func() bool) bool {
			GinkgoHelper()
			sctx, cancel := context.WithCancel(o.as(ctx))
			defer cancel()
			st, err := o.streamLogs.WatchLog(sctx, &threshv1.WatchLogRequest{JobId: job, After: cursor})
			Expect(err).NotTo(HaveOccurred())
			defer func() { _ = st.Close() }()
			for {
				m, err := st.Receive()
				if errors.Is(err, io.EOF) {
					return true
				}
				Expect(err).NotTo(HaveOccurred())
				if len(m.GetContent()) > 0 {
					if next >= 0 {
						Expect(m.GetOffset()).To(Equal(next), "bytes arrive in order with none missed or repeated")
					}
					got.Write(m.GetContent())
					next = m.GetOffset() + int64(len(m.GetContent()))
				}
				cursor = m.GetCursor()
				if stop() {
					return false
				}
			}
		}
		By("disconnecting once line 300 has arrived")
		for !strings.Contains(got.String(), "line 0300") {
			watch(func() bool { return strings.Contains(got.String(), "line 0300") })
		}
		Expect(got.String()).NotTo(ContainSubstring("line 1000"), "the job was still printing")

		By("resuming from the last cursor until the log is complete")
		complete := func() bool {
			r, err := o.logs.GetLog(o.as(ctx), &threshv1.GetLogRequest{JobId: job, Offset: next, MaxBytes: 1})
			Expect(err).NotTo(HaveOccurred())
			return r.GetComplete()
		}
		Eventually(ctx, func() bool { return watch(func() bool { return false }) && complete() }).
			WithTimeout(3 * time.Minute).WithPolling(time.Millisecond).Should(BeTrue())

		var numbers []string
		for _, m := range countLine.FindAllStringSubmatch(agentFraming.ReplaceAllString(got.String(), ""), -1) {
			numbers = append(numbers, m[1])
		}
		want := make([]string, 1000)
		for i := range want {
			want[i] = fmt.Sprintf("%04d", i+1)
		}
		Expect(numbers).To(Equal(want))
		Expect(got.String()).To(Equal(string(logOf(ctx, job))), "the tail is the log, byte for byte")
	}, SpecTimeout(5*time.Minute))

	It("resumes an event watch after its 5th event with nothing missed or repeated, and ends a quiet watch with its cursor", Label(testsupport.Req(33)), func(ctx SpecContext) {
		o := newObserver(ctx)
		build := submitted(ctx, "two-steps.yml")
		// watch reads one stream after cursor, adding each event's cursor to
		// seen, until stop says so; it returns the last cursor and whether
		// the build ended.
		type seen struct {
			cursors []string
			ended   bool
		}
		watch := func(cursor string, s *seen, stop func() bool) string {
			GinkgoHelper()
			sctx, cancel := context.WithCancel(o.as(ctx))
			defer cancel()
			st, err := o.events.WatchEvents(sctx, &threshv1.WatchEventsRequest{BuildId: build, After: cursor})
			Expect(err).NotTo(HaveOccurred())
			defer func() { _ = st.Close() }()
			for {
				m, err := st.Receive()
				if errors.Is(err, io.EOF) {
					return cursor
				}
				Expect(err).NotTo(HaveOccurred())
				cursor = m.GetCursor()
				if e := m.GetEvent(); e != nil {
					s.cursors = append(s.cursors, cursor)
					switch e.GetBuild().GetState() {
					case threshv1.BuildState_BUILD_STATE_PASSED, threshv1.BuildState_BUILD_STATE_FAILED:
						s.ended = true
					}
				}
				if stop() {
					return cursor
				}
			}
		}
		var resumed seen
		cursor := ""
		By("disconnecting after the 5th event")
		for len(resumed.cursors) < 5 {
			cursor = watch(cursor, &resumed, func() bool { return len(resumed.cursors) == 5 })
		}
		Expect(resumed.ended).To(BeFalse(), "the build was still running")
		By("resuming with the last cursor until the build ends")
		Eventually(ctx, func() bool {
			cursor = watch(cursor, &resumed, func() bool { return resumed.ended })
			return resumed.ended
		}).WithTimeout(3 * time.Minute).WithPolling(time.Millisecond).Should(BeTrue())

		var whole seen
		watch("", &whole, func() bool { return whole.ended })
		Expect(len(whole.cursors)).To(BeNumerically(">", 5))
		Expect(resumed.cursors).To(Equal(whole.cursors), "the resumed watch saw every event once, in order")

		By("ending a watch with nothing to send after the maximum duration, with a cursor to resume from")
		start := time.Now()
		var quiet seen
		last := watch(cursor, &quiet, func() bool { return false })
		Expect(time.Since(start)).To(BeNumerically("~", streamMax, 3*time.Second))
		Expect(quiet.cursors).To(BeEmpty())
		Expect(last).NotTo(BeEmpty())
		watch(last, &quiet, func() bool { return false })
		Expect(quiet.cursors).To(BeEmpty(), "the cursor resumes after the build's last event")
	}, SpecTimeout(5*time.Minute))
})
