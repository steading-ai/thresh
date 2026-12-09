package main

import (
	"fmt"
	"strings"
)

// Blocks are the generated parts of docs/capacity.md, by marker name.
func (m Model) Blocks() map[string]string {
	return map[string]string{"workload": m.workload(), "headroom": m.headroom(), "cost": m.cost()}
}

func (m Model) src() string {
	return fmt.Sprintf("[%s](load/report.md#%s)", m.Sc.Name, m.Sc.Anchor)
}

func (m Model) workload() string {
	var b strings.Builder
	n := float64(m.Sc.Jobs)
	fmt.Fprintf(&b, "The scenario is %s, `N = %d` jobs. Read and write units are the scenario's means per request, times the rate; concurrency is the rate times the request's p95 latency on the local stack, which stands in for its duration on Lambda until the measurement plan measures that.\n\n", m.src(), m.Sc.Jobs)
	b.WriteString("| Edge operation | Source of the rate | Requests a second | Read units a second | Write units a second | Concurrency |\n|---|---|---:|---:|---:|---:|\n")
	for _, op := range m.Ops {
		o := m.Sc.Edge[op]
		var source string
		switch op {
		case "logs.chunk.upload":
			source = fmt.Sprintf("`chunks_interval_seconds = %.0f` ([`cmd/edge`](../cmd/edge/main.go)), a chunk a second while the job writes", chunksInterval)
		case "job.state":
			source = fmt.Sprintf("`job_status_interval = %.0f` ([`cmd/edge`](../cmd/edge/main.go))", jobStatusInterval)
		case "agent.heartbeat":
			source = fmt.Sprintf("`heartbeat_interval = %.0f` ([`cmd/edge`](../cmd/edge/main.go))", heartbeatInterval)
		default:
			source = fmt.Sprintf("`%d / N = %.2f` a job, %s", o.Requests, float64(o.Requests)/n, m.src())
		}
		fmt.Fprintf(&b, "| `%s` | %s | `%s = %s` | `%s × %.2f = %s` | `%s × %.2f = %s` | `%s × %.3f = %s` |\n", op, source,
			rateFormula(op), num(m.Rate[op]), num(m.Rate[op]), o.Read, num(m.Read[op]), num(m.Rate[op]), o.Write, num(m.Write[op]), num(m.Rate[op]), o.P95/1000, num(m.Conc[op]))
	}
	var er, ew, ec float64
	for _, op := range m.Ops {
		er, ew, ec = er+m.Read[op], ew+m.Write[op], ec+m.Conc[op]
	}
	fmt.Fprintf(&b, "| **All** | | `R = %s` | `%s` | `%s` | `%s` |\n\n", num(m.R), eq(er), eq(ew), eq(ec))

	extra := D/heartbeatInterval - float64(m.Sc.Edge["agent.heartbeat"].Requests)/n
	b.WriteString("| Function | Invocations a job | Invocations a second | Read units a second | Write units a second | Concurrency |\n|---|---|---:|---:|---:|---:|\n")
	for _, fn := range m.Funcs {
		f := m.Sc.Funcs[fn]
		var perJob string
		switch fn {
		case "reactor", "timers":
			perJob = fmt.Sprintf("`%d / N + %.1f = %.2f`: the scenario's, and at most one more for each of the job's heartbeats past the scenario's, as each adds a stream record and a heartbeat-loss message ([ADR 0003](adr/0003-events-and-deadlines.md)), %s", f.Invocations, extra, float64(f.Invocations)/n+extra, m.src())
		case "compactor":
			perJob = fmt.Sprintf("`1`, a compaction each job that ends, of `%.0f` seconds for the model's 600 chunks ([ADR 0008](adr/0008-log-storage.md)); units from %s, whose jobs wrote `%d / N = %.1f` chunks and took %.0f ms, the reads scaled to 600 chunks (`600 / %.1f = %.1f`)", compactorSeconds, m.src(), m.Sc.Edge["logs.chunk.upload"].Requests, float64(m.Sc.Edge["logs.chunk.upload"].Requests)/float64(m.Sc.Jobs), f.Ms, float64(m.Sc.Edge["logs.chunk.upload"].Requests)/float64(m.Sc.Jobs), m.ChunkScale())
		default:
			perJob = fmt.Sprintf("`%d / N = %.2f`, %s", f.Invocations, float64(f.Invocations)/n, m.src())
		}
		seconds, read := f.Ms/1000, f.Read
		if fn == "compactor" {
			seconds, read = compactorSeconds, f.Read*m.ChunkScale()
		}
		fmt.Fprintf(&b, "| `%s` | %s | `%s` | `%s × %.2f = %s` | `%s × %.2f = %s` | `%s × %.3f = %s` |\n", fn, perJob,
			eq(m.Inv[fn]), num(m.Inv[fn]), read, num(m.FRead[fn]), num(m.Inv[fn]), f.Write, num(m.FWrite[fn]), num(m.Inv[fn]), seconds, num(m.FConc[fn]))
	}
	fmt.Fprintf(&b, "| **With the edge** | | `%s` | `reads = %s` | `writes = %s` | `concurrency = %s` |\n\n", eq(m.Invocations), num(m.Reads), num(m.Writes), num(m.Concurrency))

	records := float64(m.Sc.Records) / n
	timerSends := E/heartbeatInterval + sqsDeadlinesPerJob*m.J
	b.WriteString("| Other work | Source | A second |\n|---|---|---:|\n")
	fmt.Fprintf(&b, "| Stream records the reactor takes | `%d / N = %.1f` a job in %s, and one a heartbeat past the scenario's; chunks never reach it ([`internal/infra/defs`](../internal/infra/defs/mapping.go)) | `(%.1f + %.1f) × J = %s` |\n", m.Sc.Records, records, m.src(), records, extra, num((records+extra)*m.J))
	fmt.Fprintf(&b, "| SQS messages, timers queue | a heartbeat-loss message a heartbeat, and the acquire window, accepted-not-started and teardown grace once a job ([ADR 0003](adr/0003-events-and-deadlines.md)) | `E / 60 + 3 × J = %s` |\n", num(timerSends))
	fmt.Fprintf(&b, "| SQS messages, scheduling queue | at least one a scheduler invocation | `≥ %s` |\n", num(m.Inv["scheduler"]))
	fmt.Fprintf(&b, "| SQS messages, compaction queue | one a job ([ADR 0008](adr/0008-log-storage.md)) | `J = %s` |\n", num(m.J))
	fmt.Fprintf(&b, "| Scheduler schedules created, and as many deleted | job expiry and environment lifetime each job, and job timeout and build lifetime when a step sets one and a build has one job ([ADR 0003](adr/0003-events-and-deadlines.md)) | `2 × J = %s` to `4 × J = %s` |\n", num(schedulesPerJobMin*m.J), num(schedulesPerJobMax*m.J))
	fmt.Fprintf(&b, "| S3 PUT-class requests | the compacted log's multipart upload, created, one part and completed, and its offset table, each job ([ADR 0008](adr/0008-log-storage.md)); a chunk over 7 KiB adds one, and the scenario's chunks never are | `4 × J = %s` |\n", num(compactionPutsPerJob*m.J))
	fmt.Fprintf(&b, "| KMS `Sign` | one acquisition token an environment ([`internal/creds`](../internal/creds/acquisition.go)), and an OIDC token for each job that asks for one | `J = %s`, more with OIDC |\n", num(signsPerJob*m.J))
	fmt.Fprintf(&b, "| STS `AssumeRole` | one each time a job with workload identity fetches its credentials ([ADR 0004](adr/0004-credentials-and-isolation.md)) | at most `J = %s` while every job has one |\n", num(m.J))
	return b.String()
}

func rateFormula(op string) string {
	switch op {
	case "logs.chunk.upload":
		return "E × 1"
	case "job.state":
		return "E / 5"
	case "agent.heartbeat":
		return "E / 60"
	}
	return "n / N × J"
}

func (m Model) headroom() string {
	var b strings.Builder
	b.WriteString("| Limit | Model | Ratio | Reaches the limit at |\n|---|---|---:|---:|\n")
	for _, l := range m.Limits() {
		ratio := l.Use / l.Max
		var at string
		switch l.Scales {
		case "E":
			at = fmt.Sprintf("`E = %.0f / %.4f = %s`", E, ratio, num(E/ratio))
		case "J":
			at = fmt.Sprintf("`J = %.2f / %.5f = %s` jobs a second", m.J, ratio, num(m.J/ratio))
		default:
			at = "doesn't grow"
		}
		source := "[^" + l.Source + "]"
		if strings.HasPrefix(l.Source, "(") {
			source = " " + l.Source
		}
		fmt.Fprintf(&b, "| %s%s | `%s = %s` | `%s / %s = %s` | %s |\n", l.Name, source, l.Model, num(l.Use), num(l.Use), num(l.Max), pct(ratio), at)
	}
	first, hard := m.first()
	fmt.Fprintf(&b, "\n**As environments grow, the first quota reached is \"%s\",** at about `E = %s` environments of these jobs; it is adjustable.[^%s] Its order among the next few rests on the local stack's latencies and units, so the measurement plan settles which comes first. ", first.Name, num(E*first.Max/first.Use), first.Source)
	fmt.Fprintf(&b, "**The first limit no quota request lifts is the global counter's partition,** at `J = %s` jobs a second whatever the number of environments: jobs of `D = E / J = %.1f` seconds at the model's environments.[^%s] The month's spending ledger meets the same bound, and transaction conflicts and retries bring the real ceiling lower ([`docs/data-model.md`](data-model.md)). The change that lifts it is sharding the counter and the ledger, the fallback [ADR 0005](adr/0005-capacity-and-scheduling.md) leaves open.\n", num(m.J*hard.Max/hard.Use), E/(m.J*hard.Max/hard.Use), hard.Source)
	return b.String()
}

// first is the first limit to saturate as environments grow, past a new
// table's start, which grows with the table's peak, and the global
// counter's partition.
func (m Model) first() (first, hard Limit) {
	for _, l := range m.Limits() {
		if l.Scales == "E" && !strings.HasPrefix(l.Name, "A new table") && first.Name == "" {
			first = l
		}
		if strings.HasPrefix(l.Name, "Global counter") {
			hard = l
		}
	}
	return first, hard
}

func (m Model) cost() string {
	var b strings.Builder
	b.WriteString("| Item | Quantity | Price | Cost |\n|---|---|---|---:|\n")
	var total float64
	var terms []string
	for _, c := range m.Costs() {
		fmt.Fprintf(&b, "| %s | %s | %s | `$%.2f` |\n", c.Item, c.Quantity, c.Price, c.Dollars)
		total += c.Dollars
		terms = append(terms, fmt.Sprintf("%.2f", c.Dollars))
	}
	fmt.Fprintf(&b, "\n**About `$%.2f` for 1,000 job-hours** at the scenario's chunks (`%s = %.2f`).\n", total, strings.Join(terms, " + "), total)
	return b.String()
}

func eq(v float64) string { return "= " + num(v) }

func pct(r float64) string {
	switch {
	case r >= 0.1:
		return fmt.Sprintf("%.0f%%", r*100)
	case r >= 0.01:
		return fmt.Sprintf("%.1f%%", r*100)
	}
	return fmt.Sprintf("%.2f%%", r*100)
}

// num writes v with the precision its size needs.
func num(v float64) string {
	switch {
	case v >= 100:
		return fmt.Sprintf("%.0f", v)
	case v >= 10:
		return fmt.Sprintf("%.1f", v)
	}
	return fmt.Sprintf("%.2f", v)
}
