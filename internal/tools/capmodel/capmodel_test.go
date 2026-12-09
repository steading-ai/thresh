package main

import (
	"os"
	"path/filepath"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/testsupport"
)

var labels = Label(testsupport.Unit, testsupport.Docs, testsupport.Req(36))

const report = `# Load report

| Scenario | Jobs | Peak environments | Samples | Duration |
|---|---:|---:|---:|---:|
| Saturation | 100 | 200 | 10 | 1m |

## Saturation

Runnable to reservation, the wait for capacity: p50 1 ms over 1 jobs. Streams handler lag: p50 1 ms over 10 batches of 500 records in all. Scheduling passes a minute: 1.0.

### Edge operations

| Operation | Requests | p50 ms | p95 ms | p99 ms | Mean capacity units | Mean read units | Mean write units |
|---|---:|---:|---:|---:|---:|---:|---:|
| ` + "`agent.connect`" + ` | 100 | 1 | 100 | 1 | 3.00 | 2.00 | 1.00 |
| ` + "`agent.disconnect`" + ` | 50 | 1 | 100 | 1 | 3.00 | 2.00 | 1.00 |
| ` + "`agent.heartbeat`" + ` | 100 | 1 | 100 | 1 | 4.00 | 1.00 | 3.00 |
| ` + "`agent.register`" + ` | 100 | 1 | 100 | 1 | 14.00 | 4.00 | 10.00 |
| ` + "`dispatch.ping`" + ` | 50 | 1 | 100 | 1 | 4.00 | 2.00 | 2.00 |
| ` + "`job.acquire`" + ` | 100 | 1 | 100 | 1 | 23.00 | 10.00 | 13.00 |
| ` + "`job.finish`" + ` | 100 | 1 | 100 | 1 | 8.00 | 2.00 | 6.00 |
| ` + "`job.start`" + ` | 100 | 1 | 100 | 1 | 4.00 | 2.00 | 2.00 |
| ` + "`job.state`" + ` | 1000 | 1 | 10 | 1 | 2.00 | 2.00 | 0.00 |
| ` + "`logs.chunk.upload`" + ` | 5000 | 1 | 100 | 1 | 5.00 | 4.00 | 1.00 |

### DynamoDB capacity per invocation

| Function | Invocations | Mean capacity units | p99 capacity units | Mean read units | Mean write units | Mean ms | p95 ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| ` + "`compactor`" + ` | 80 | 6.00 | 7.00 | 2.00 | 4.00 | 200 | 400 |
| ` + "`reactor`" + ` | 1000 | 10.00 | 90.00 | 6.00 | 4.00 | 200 | 900 |
| ` + "`scheduler`" + ` | 100 | 30.00 | 300.00 | 15.00 | 15.00 | 500 | 2000 |
| ` + "`timers`" + ` | 100 | 2.00 | 9.00 | 1.50 | 0.50 | 10 | 50 |
`

var _ = Describe("The capacity model", labels, func() {
	BeforeEach(testsupport.ForbidNetwork)

	It("reads a scenario's jobs, operations, functions and stream records", func() {
		sc, err := Parse(report, "Saturation")
		Expect(err).NotTo(HaveOccurred())
		Expect(sc.Jobs).To(Equal(100))
		Expect(sc.Records).To(Equal(500))
		Expect(sc.Edge["logs.chunk.upload"]).To(Equal(Op{Requests: 5000, P95: 100, Read: 4, Write: 1}))
		Expect(sc.Funcs["scheduler"]).To(Equal(Function{Invocations: 100, Read: 15, Write: 15, Ms: 500}))
	})

	It("rates periodic requests by interval and the rest by job, and counts the heartbeats a longer job adds", func() {
		sc, err := Parse(report, "Saturation")
		Expect(err).NotTo(HaveOccurred())
		m, err := Build(sc)
		Expect(err).NotTo(HaveOccurred())
		j := E / D
		Expect(m.Rate["logs.chunk.upload"]).To(Equal(E))
		Expect(m.Rate["job.state"]).To(Equal(E / 5))
		Expect(m.Rate["agent.disconnect"]).To(BeNumerically("~", 0.5*j, 1e-9))
		Expect(m.Read["logs.chunk.upload"]).To(Equal(4 * E))
		Expect(m.Inv["reactor"]).To(BeNumerically("~", (10+D/60-1)*j, 1e-9), "ten a job, and one more for each of nine more heartbeats")
		Expect(m.Inv["compactor"]).To(BeNumerically("~", j, 1e-9))
		first, hard := m.first()
		Expect(first.Name).To(Equal("API Gateway account rate"), "12.3% of its rate, past concurrency at 11.5% and reads at 11.3%")
		Expect(hard.Use).To(BeNumerically("~", 4*j, 1e-9))
	})

	It("refuses a report without the scenario, and a document without the markers", func() {
		_, err := Parse(report, "Fairness")
		Expect(err).To(MatchError(ContainSubstring("no scenario Fairness")))
		_, err = Update("# Capacity\n", map[string]string{"cost": "x"})
		Expect(err).To(MatchError(ContainSubstring("around the cost block")))
	})

	It("is what docs/capacity.md carries", func() {
		root := filepath.Join("..", "..", "..")
		doc, err := os.ReadFile(filepath.Join(root, "docs", "capacity.md"))
		Expect(err).NotTo(HaveOccurred())
		rep, err := os.ReadFile(filepath.Join(root, "docs", "load", "report.md"))
		Expect(err).NotTo(HaveOccurred())
		out, err := Generate(string(doc), string(rep))
		Expect(err).NotTo(HaveOccurred())
		Expect(string(doc)).To(Equal(out), "run go run ./internal/tools/capmodel")
	})
})
