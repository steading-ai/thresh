package report_test

import (
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/test/load/report"
)

var _ = Describe("The load report", Label(testsupport.Unit, testsupport.Req(36)), func() {
	BeforeEach(testsupport.ForbidNetwork)

	t0 := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	at := func(s int) string { return t0.Add(time.Duration(s) * time.Second).Format(time.RFC3339Nano) }
	parse := func(service string, lines ...string) []report.Line {
		GinkgoHelper()
		out, err := report.Parse(service, strings.NewReader(strings.Join(lines, "\n")))
		Expect(err).NotTo(HaveOccurred())
		return out
	}

	It("measures a scenario from the lines in its window, skipping lines that aren't JSON", func() {
		var lines []report.Line
		lines = append(lines, parse("edge",
			`START RequestId: 1 Version: $LATEST`,
			`{"time":"`+at(1)+`","msg":"edge request","op":"job.acquire","status":200,"duration_ms":10,"capacity_units":4,"read_units":1,"write_units":3}`,
			`{"time":"`+at(2)+`","msg":"edge request","op":"job.acquire","status":200,"duration_ms":30,"capacity_units":6}`,
			`{"time":"`+at(3)+`","msg":"edge request","op":"job.finish","status":200,"duration_ms":20,"capacity_units":8}`,
			`{"time":"`+at(100)+`","msg":"edge request","op":"job.finish","status":200,"duration_ms":999}`,
		)...)
		lines = append(lines, parse("shim-gateway", `{"time":"`+at(1)+`","msg":"invoked","function":"edge"}`, `{"time":"`+at(2)+`","msg":"invoked","function":"edge"}`)...)
		lines = append(lines, parse("shim-streams", `{"time":"`+at(2)+`","msg":"delivered","function":"reactor","records":3,"lag_ms":120}`)...)
		lines = append(lines, parse("shim-sqs-scheduler", `{"time":"`+at(2)+`","msg":"invoked","function":"scheduler","messages":1}`)...)
		lines = append(lines, parse("shim-timers", `{"time":"`+at(4)+`","msg":"fired","target":"arn:timers"}`)...)
		lines = append(lines, parse("scheduler",
			`{"time":"`+at(2)+`","msg":"scheduling pass","queue":"q"}`,
			`{"time":"`+at(3)+`","msg":"invocation","function":"scheduler","duration_ms":40,"capacity_units":5,"read_units":2,"write_units":3}`,
		)...)
		lines = append(lines, parse("thresh-load",
			`{"time":"`+at(5)+`","msg":"provision requested","job_id":"J","admitted":false}`,
			`{"time":"`+at(6)+`","msg":"provision requested","job_id":"J","admitted":true}`,
		)...)
		sc := report.Scenario{Name: "s", From: t0, To: t0.Add(60 * time.Second), Jobs: 1, Peak: 1, Samples: 3, Created: map[string]time.Time{"J": t0.Add(time.Second)}, Reserved: map[string]time.Time{"J": t0.Add(3 * time.Second)}}
		m := report.Measure(sc, lines)

		Expect(m.Edge["job.acquire"]).To(And(HaveField("N", 2), HaveField("P50", 10.0), HaveField("P99", 30.0)))
		Expect(m.Edge["job.finish"].N).To(Equal(1), "the line outside the window is left out")
		Expect(m.EdgeUnits["job.acquire"].Mean).To(Equal(5.0))
		Expect(m.EdgeRead["job.acquire"]).To(And(HaveField("N", 1), HaveField("Mean", 1.0)))
		Expect(m.EdgeWrite["job.acquire"].Mean).To(Equal(3.0))
		Expect(m.Queued).To(And(HaveField("N", 1), HaveField("P50", 2000.0)), "from runnable to the reservation")
		Expect(m.Provision).To(And(HaveField("N", 1), HaveField("P50", 2000.0)), "from the reservation to the first request, admitted or not")
		Expect(m.StreamLag.Max).To(Equal(120.0))
		Expect(m.PassesPerMinute).To(Equal(1.0))
		Expect(m.FunctionUnits["scheduler"].Mean).To(Equal(5.0))
		Expect(m.FunctionRead["scheduler"].Mean).To(Equal(2.0))
		Expect(m.FunctionWrite["scheduler"].Mean).To(Equal(3.0))
		Expect(m.FunctionDuration["scheduler"].Mean).To(Equal(40.0))
		Expect(m.StreamRecords).To(Equal(3))
		Expect(m.Invocations).To(Equal(map[string]map[string]int{
			"gateway": {"edge": 2}, "streams": {"reactor": 1}, "sqs": {"scheduler": 1}, "timers": {"arn:timers": 1},
		}))

		var out strings.Builder
		Expect(report.Render(&out, report.Header{Commit: "abc123", Machine: "a test machine", At: t0, Command: "mise run test:load"}, []report.Measurements{m})).To(Succeed())
		Expect(out.String()).To(And(ContainSubstring("from commit `abc123`, on a test machine"), ContainSubstring("| s | 1 | 1 | 3 | 1m0s |"),
			ContainSubstring("| `job.acquire` | 2 | 10 | 30 | 30 | 5.00 |"), ContainSubstring("| gateway | `edge` | 2 |")))
	})

	It("measures a run against AWS from the agents' exchanges and the suite's retries in its window, and names what needs CloudWatch", func() {
		ms := func(n int) time.Duration { return time.Duration(n) * time.Millisecond }
		xs := []report.Exchange{
			{Op: "job.acquire", Sent: t0.Add(time.Second), Took: ms(40), Status: 200},
			{Op: "job.acquire", Sent: t0.Add(2 * time.Second), Took: ms(60), Status: 429},
			{Op: "job.acquire", Sent: t0.Add(3 * time.Second), Took: ms(80), Status: 503},
			{Op: "job.acquire", Sent: t0.Add(4 * time.Second), Took: ms(90), Status: 0},
			{Op: "job.acquire", Sent: t0.Add(5 * time.Second), Took: ms(10), Status: 409},
			{Op: "job.acquire", Sent: t0.Add(6 * time.Second), Took: ms(5000), Canceled: true},
			{Op: "job.finish", Sent: t0.Add(100 * time.Second), Took: ms(999), Status: 200},
		}
		retries := []report.Retry{
			{At: t0.Add(time.Second), Retried: report.Retried{Call: "GetBuild", Reason: "unavailable"}},
			{At: t0.Add(2 * time.Second), Retried: report.Retried{Call: "GetBuild", Reason: "unavailable"}},
			{At: t0.Add(200 * time.Second), Retried: report.Retried{Call: "GetLog", Reason: "unavailable"}},
		}
		sc := report.Scenario{Name: "s", From: t0, To: t0.Add(60 * time.Second), Jobs: 1, Peak: 1, Samples: 3, Created: map[string]time.Time{"J": t0.Add(time.Second)}, Reserved: map[string]time.Time{"J": t0.Add(3 * time.Second)}}
		injected := []report.Injected{{From: t0.Add(-time.Minute), To: t0.Add(30 * time.Second), N: 4}, {From: t0.Add(300 * time.Second), To: t0.Add(400 * time.Second), N: 9}}
		m := report.MeasureClient(sc, report.Client{Exchanges: xs, Retries: retries, Injected: injected})

		Expect(m.Agents).To(HaveLen(1), "the exchange outside the window is left out")
		Expect(m.Agents["job.acquire"].Latency).To(And(HaveField("N", 5), HaveField("P50", 60.0), HaveField("Max", 90.0)))
		Expect(m.Agents["job.acquire"].Answers).To(Equal(map[string]int{"2xx": 1, "429": 1, "5xx": 1, "none": 1, "4xx": 1}))
		Expect(m.Agents["job.acquire"].Canceled).To(Equal(1), "the canceled request is counted apart, out of the latencies")
		Expect(m.Injected).To(Equal(4))
		Expect(m.Retries).To(Equal(map[report.Retried]int{{Call: "GetBuild", Reason: "unavailable"}: 2}))
		Expect(m.Queued).To(And(HaveField("N", 1), HaveField("P50", 2000.0)))

		var out strings.Builder
		Expect(report.RenderAWS(&out, report.Header{Commit: "abc123", Machine: "the sandbox", At: t0, Command: "go tool ginkgo", Lambda: &report.Concurrency{Total: 1000, Unreserved: 400}, Notes: []string{"a check made otherwise"}}, []report.Measurements{m})).To(Succeed())
		Expect(out.String()).To(And(
			ContainSubstring("# Load report on AWS"), ContainSubstring("against the sandbox"),
			ContainSubstring("| s | 1 | 1 | 3 | 1m0s |"),
			ContainSubstring("| `job.acquire` | 5 | 60 | 90 | 90 | 1 | 1 | 1 | 1 | 1 | 1 |"),
			ContainSubstring("- a check made otherwise"),
			ContainSubstring("includes the 4 requests the fault proxy answered 503 itself"),
			ContainSubstring("| GetBuild | `unavailable` | 2 |"),
			ContainSubstring("Needs CloudWatch"),
			ContainSubstring("1000 concurrent executions, 400 of them unreserved"),
		))
	})
})
