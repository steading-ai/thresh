// Package report measures a load run from the local stack's logs and
// writes the measurements as docs/load/report.md (R36). Every figure comes
// from a line some process logged while a scenario ran:
//
//   - edge latency and DynamoDB capacity per operation, from the edge's
//     "edge request" access lines;
//   - the time from a job becoming runnable to its environment's
//     reservation, which is the wait for capacity, from the job's
//     created_at, since the scenarios' steps depend on nothing, and the
//     environment's reserved_at;
//   - the time from the reservation to the load driver's first
//     "provision requested" line for the job, admitted or not, which is
//     the control plane's own latency;
//   - DynamoDB capacity per invocation of the reactor, scheduler and
//     timers, from their "invocation" lines;
//   - the streams handler's lag, from the streams shim's "delivered"
//     lines;
//   - scheduling passes a minute, from the scheduler's "scheduling pass"
//     lines;
//   - Lambda invocations per function, from the gateway shim's and the
//     SQS shims' "invoked" lines, the streams shim's "delivered" lines and
//     the timers shim's "fired" lines.
//
// A run against a deployment in AWS has no such lines: they are in
// CloudWatch, which the suite doesn't read. MeasureClient measures it
// from what the suite's own process saw instead, and RenderAWS writes
// docs/load/report-aws.md:
//
//   - each edge operation's latency and answers as the synthetic agents
//     saw them, from their exchanges (Exchange), leaving out of the
//     latencies the requests an agent's termination canceled, and
//     counting the 503s the fault proxy answered itself apart (Injected);
//   - the time from a job becoming runnable to its environment's
//     reservation, from the items, as above;
//   - the calls of the suite's own that AWS throttled or failed and that
//     it retried (Retry).
package report

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"math"
	"slices"
	"sort"
	"strings"
	"time"
)

// Line is one JSON log line of a service.
type Line struct {
	Service string
	Time    time.Time
	Msg     string
	Fields  map[string]any
}

// Parse reads service's log, keeping the JSON lines that carry a time and
// a message and skipping the rest, such as the Lambda emulator's own.
func Parse(service string, r io.Reader) ([]Line, error) {
	var out []Line
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		text := sc.Bytes()
		if len(text) == 0 || text[0] != '{' {
			continue
		}
		var f map[string]any
		if json.Unmarshal(text, &f) != nil {
			continue
		}
		at, _ := f["time"].(string)
		t, err := time.Parse(time.RFC3339Nano, at)
		if err != nil {
			continue
		}
		msg, _ := f["msg"].(string)
		if msg == "" {
			msg, _ = f["message"].(string)
		}
		out = append(out, Line{Service: service, Time: t, Msg: msg, Fields: f})
	}
	return out, sc.Err()
}

// Scenario is one scenario's run: its window, and what the spec saw.
type Scenario struct {
	Name string
	// From and To bound the lines that are the scenario's.
	From, To time.Time
	Jobs     int
	// Peak is the most environments the global counter held in any of
	// Samples samples.
	Peak, Samples int
	// Created is when each of its jobs' items was written, and Reserved
	// when its first environment was reserved, by job ID.
	Created, Reserved map[string]time.Time
}

// Stats summarise a set of values.
type Stats struct {
	N                  int
	P50, P95, P99, Max float64
	Mean               float64
}

func stats(vs []float64) Stats {
	if len(vs) == 0 {
		return Stats{}
	}
	s := slices.Clone(vs)
	slices.Sort(s)
	pct := func(p float64) float64 {
		i := int(math.Ceil(p*float64(len(s)))) - 1
		return s[max(0, min(i, len(s)-1))]
	}
	var sum float64
	for _, v := range s {
		sum += v
	}
	return Stats{N: len(s), P50: pct(0.50), P95: pct(0.95), P99: pct(0.99), Max: s[len(s)-1], Mean: sum / float64(len(s))}
}

// Measurements are one scenario's figures.
type Measurements struct {
	Scenario Scenario
	// Edge is each operation's latency in milliseconds; EdgeUnits the
	// DynamoDB capacity units each of its requests consumed, and
	// EdgeRead and EdgeWrite those it read and wrote.
	Edge, EdgeUnits, EdgeRead, EdgeWrite map[string]Stats
	// Queued is the time in milliseconds from runnable to the
	// reservation; Provision from the reservation to the first
	// provisioning request, over the jobs the driver was asked for.
	Queued, Provision Stats
	// FunctionUnits is the DynamoDB capacity units each invocation of a
	// function consumed, by function, FunctionRead and FunctionWrite
	// those it read and wrote, and FunctionDuration its duration in
	// milliseconds.
	FunctionUnits, FunctionRead, FunctionWrite, FunctionDuration map[string]Stats
	// StreamRecords is the records the streams shim delivered.
	StreamRecords int
	// StreamLag is the streams handler's lag in milliseconds, per batch.
	StreamLag Stats
	// PassesPerMinute is the scheduler's passes over the scenario's
	// minutes.
	PassesPerMinute float64
	// Invocations is each function's invocations, by the shim that made
	// them: "gateway", "streams", "sqs" or "timers".
	Invocations map[string]map[string]int
	// Agents is each edge operation as the synthetic agents saw it, by
	// operation, and Retries the suite's own calls it retried, by call
	// and reason: only MeasureClient measures them.
	Agents  map[string]AgentOp
	Retries map[Retried]int
	// Injected is the requests the fault proxy answered itself under the
	// rules in force during the scenario, which Agents counts among the
	// 5xx.
	Injected int
}

// Exchange is one request a synthetic agent sent to the edge and the
// answer it got, as the agent timed it.
type Exchange struct {
	Op   string
	Sent time.Time
	Took time.Duration
	// Status is the answer's status, or 0 when none came.
	Status int
	// Canceled is whether the request was canceled, as stopping the
	// agent once its environment ended cancels one in flight.
	Canceled bool
	// Env and Job are the environment the agent ran for and its job.
	Env, Job string
}

// Injected is how many requests the fault proxy answered with an error
// of its own, without forwarding them, while one set of its rules was in
// force, From when it was set To when it was replaced.
type Injected struct {
	From, To time.Time
	N        int
}

// Client is what a run against AWS measured in the suite's process.
type Client struct {
	Exchanges []Exchange
	Retries   []Retry
	Injected  []Injected
}

// Retry is one call of the suite's own, to the native API or Parameter
// Store, that was throttled or failed in a way a retry can change, and
// was retried.
type Retry struct {
	At time.Time
	Retried
}

// Retried names a retried call and why it was retried, such as a
// Connect code or an AWS error code.
type Retried struct {
	Call, Reason string
}

// AgentOp is one edge operation as the agents saw it.
type AgentOp struct {
	// Latency is its requests' latency in milliseconds, whatever their
	// answer, but for those canceled.
	Latency Stats
	// Answers counts the answers of the requests Latency measures by
	// class (Class).
	Answers map[string]int
	// Canceled is the requests canceled before an answer.
	Canceled int
}

// Class is the class an answer's status is counted in: "429" alone,
// since it is the edge's throttling, "none" for no answer, and "2xx" to
// "5xx" for the rest.
func Class(status int) string {
	switch status {
	case 0:
		return "none"
	case 429:
		return "429"
	}
	return fmt.Sprintf("%dxx", status/100)
}

func num(f map[string]any, k string) (float64, bool) {
	v, ok := f[k].(float64)
	return v, ok
}

func str(f map[string]any, k string) string {
	v, _ := f[k].(string)
	return v
}

// Measure computes sc's measurements from lines, keeping those in its
// window.
func Measure(sc Scenario, lines []Line) Measurements {
	m := Measurements{Scenario: sc, Invocations: map[string]map[string]int{}}
	edge, edgeUnits, fnUnits := map[string][]float64{}, map[string][]float64{}, map[string][]float64{}
	edgeRead, edgeWrite, fnRead, fnWrite, fnDuration := map[string][]float64{}, map[string][]float64{}, map[string][]float64{}, map[string][]float64{}, map[string][]float64{}
	var lag, wait []float64
	passes := 0
	requested := map[string]time.Time{}
	count := func(shim, function string) {
		if m.Invocations[shim] == nil {
			m.Invocations[shim] = map[string]int{}
		}
		m.Invocations[shim][function]++
	}
	for _, l := range lines {
		if l.Time.Before(sc.From) || l.Time.After(sc.To) {
			continue
		}
		f := l.Fields
		switch {
		case l.Msg == "edge request":
			op := str(f, "op")
			if d, ok := num(f, "duration_ms"); ok {
				edge[op] = append(edge[op], d)
			}
			if u, ok := num(f, "capacity_units"); ok {
				edgeUnits[op] = append(edgeUnits[op], u)
			}
			if u, ok := num(f, "read_units"); ok {
				edgeRead[op] = append(edgeRead[op], u)
			}
			if u, ok := num(f, "write_units"); ok {
				edgeWrite[op] = append(edgeWrite[op], u)
			}
		case l.Msg == "invocation":
			if u, ok := num(f, "capacity_units"); ok {
				fnUnits[str(f, "function")] = append(fnUnits[str(f, "function")], u)
			}
			if u, ok := num(f, "read_units"); ok {
				fnRead[str(f, "function")] = append(fnRead[str(f, "function")], u)
			}
			if u, ok := num(f, "write_units"); ok {
				fnWrite[str(f, "function")] = append(fnWrite[str(f, "function")], u)
			}
			if d, ok := num(f, "duration_ms"); ok {
				fnDuration[str(f, "function")] = append(fnDuration[str(f, "function")], d)
			}
		case l.Msg == "delivered":
			count("streams", str(f, "function"))
			if n, ok := num(f, "records"); ok {
				m.StreamRecords += int(n)
			}
			if d, ok := num(f, "lag_ms"); ok {
				lag = append(lag, d)
			}
		case l.Msg == "invoked" && l.Service == "shim-gateway":
			count("gateway", str(f, "function"))
		case l.Msg == "invoked":
			count("sqs", str(f, "function"))
		case l.Msg == "fired":
			count("timers", str(f, "target"))
		case l.Msg == "scheduling pass":
			passes++
		case l.Msg == "provision requested":
			job := str(f, "job_id")
			if t, ok := requested[job]; !ok || l.Time.Before(t) {
				requested[job] = l.Time
			}
		}
	}
	for job, t := range requested {
		if r, ok := sc.Reserved[job]; ok {
			wait = append(wait, float64(t.Sub(r).Milliseconds()))
		}
	}
	m.Queued = queued(sc)
	m.Edge, m.EdgeUnits, m.FunctionUnits = summarise(edge), summarise(edgeUnits), summarise(fnUnits)
	m.EdgeRead, m.EdgeWrite = summarise(edgeRead), summarise(edgeWrite)
	m.FunctionRead, m.FunctionWrite, m.FunctionDuration = summarise(fnRead), summarise(fnWrite), summarise(fnDuration)
	m.StreamLag, m.Provision = stats(lag), stats(wait)
	if minutes := sc.To.Sub(sc.From).Minutes(); minutes > 0 {
		m.PassesPerMinute = float64(passes) / minutes
	}
	return m
}

// queued is the time from each of sc's jobs becoming runnable to its
// environment's reservation.
func queued(sc Scenario) Stats {
	var vs []float64
	for job, r := range sc.Reserved {
		if c, ok := sc.Created[job]; ok {
			vs = append(vs, float64(r.Sub(c).Milliseconds()))
		}
	}
	return stats(vs)
}

// MeasureClient computes sc's measurements from what the suite's process
// saw, keeping the exchanges sent, the retries made and the injections
// counted in its window.
func MeasureClient(sc Scenario, c Client) Measurements {
	m := Measurements{Scenario: sc, Queued: queued(sc), Agents: map[string]AgentOp{}, Retries: map[Retried]int{}}
	within := func(t time.Time) bool { return !t.Before(sc.From) && !t.After(sc.To) }
	latency := map[string][]float64{}
	for _, x := range c.Exchanges {
		if !within(x.Sent) {
			continue
		}
		op := m.Agents[x.Op]
		if op.Answers == nil {
			op.Answers = map[string]int{}
		}
		if x.Canceled {
			op.Canceled++
		} else {
			latency[x.Op] = append(latency[x.Op], float64(x.Took.Microseconds())/1000)
			op.Answers[Class(x.Status)]++
		}
		m.Agents[x.Op] = op
	}
	for name, vs := range latency {
		op := m.Agents[name]
		op.Latency = stats(vs)
		m.Agents[name] = op
	}
	for _, r := range c.Retries {
		if within(r.At) {
			m.Retries[r.Retried]++
		}
	}
	for _, in := range c.Injected {
		if !in.To.Before(sc.From) && !in.From.After(sc.To) {
			m.Injected += in.N
		}
	}
	return m
}

func summarise(by map[string][]float64) map[string]Stats {
	out := make(map[string]Stats, len(by))
	for k, vs := range by {
		out[k] = stats(vs)
	}
	return out
}

// Header is what the report says about the run as a whole.
type Header struct {
	Commit  string
	Machine string
	At      time.Time
	Command string
	// Lambda is the account's Lambda concurrency when a run against AWS
	// began; RenderAWS says it wasn't read when nil.
	Lambda *Concurrency
	// Notes are what RenderAWS lists about the run as a whole, such as
	// the checks it made otherwise than the local run does, or skipped.
	Notes []string
}

// Concurrency is an account's Lambda concurrency: the most executions it
// runs at once, and what is left of that once every function's reserved
// concurrency is taken out.
type Concurrency struct {
	Total, Unreserved int
}

// Render writes the report.
func Render(w io.Writer, h Header, ms []Measurements) error {
	var b strings.Builder
	fmt.Fprintf(&b, "# Load report\n\n")
	fmt.Fprintf(&b, "Generated by `%s` at %s from commit `%s`, on %s. The run regenerates this file; `docs/load/README.md` says what each figure is measured from.\n\n", h.Command, h.At.UTC().Format(time.RFC3339), h.Commit, h.Machine)
	fmt.Fprintf(&b, "| Scenario | Jobs | Peak environments | Samples | Duration |\n|---|---:|---:|---:|---:|\n")
	for _, m := range ms {
		sc := m.Scenario
		fmt.Fprintf(&b, "| %s | %d | %d | %d | %s |\n", sc.Name, sc.Jobs, sc.Peak, sc.Samples, sc.To.Sub(sc.From).Round(time.Second))
	}
	for _, m := range ms {
		fmt.Fprintf(&b, "\n## %s\n\n", m.Scenario.Name)
		fmt.Fprintf(&b, "Runnable to reservation, the wait for capacity: %s ms over %d jobs. Reservation to first provisioning request: %s ms over %d jobs. Streams handler lag: %s ms over %d batches of %d records in all. Scheduling passes a minute: %.1f.\n\n",
			pcts(m.Queued), m.Queued.N, pcts(m.Provision), m.Provision.N, pcts(m.StreamLag), m.StreamLag.N, m.StreamRecords, m.PassesPerMinute)
		fmt.Fprintf(&b, "### Edge operations\n\n| Operation | Requests | p50 ms | p95 ms | p99 ms | Mean capacity units | Mean read units | Mean write units |\n|---|---:|---:|---:|---:|---:|---:|---:|\n")
		for _, op := range sorted(m.Edge) {
			s := m.Edge[op]
			fmt.Fprintf(&b, "| `%s` | %d | %.0f | %.0f | %.0f | %.2f | %.2f | %.2f |\n", nameOr(op, "unrouted"), s.N, s.P50, s.P95, s.P99, m.EdgeUnits[op].Mean, m.EdgeRead[op].Mean, m.EdgeWrite[op].Mean)
		}
		fmt.Fprintf(&b, "\n### Function invocations\n\n| Shim | Function | Invocations |\n|---|---|---:|\n")
		for _, shim := range sorted(m.Invocations) {
			for _, fn := range sorted(m.Invocations[shim]) {
				fmt.Fprintf(&b, "| %s | `%s` | %d |\n", shim, fn, m.Invocations[shim][fn])
			}
		}
		fmt.Fprintf(&b, "\n### DynamoDB capacity per invocation\n\n| Function | Invocations | Mean capacity units | p99 capacity units | Mean read units | Mean write units | Mean ms | p95 ms |\n|---|---:|---:|---:|---:|---:|---:|---:|\n")
		for _, fn := range sorted(m.FunctionUnits) {
			s, d := m.FunctionUnits[fn], m.FunctionDuration[fn]
			fmt.Fprintf(&b, "| `%s` | %d | %.2f | %.2f | %.2f | %.2f | %.0f | %.0f |\n", fn, s.N, s.Mean, s.P99, m.FunctionRead[fn].Mean, m.FunctionWrite[fn].Mean, d.Mean, d.P95)
		}
	}
	_, err := io.WriteString(w, b.String())
	return err
}

// RenderAWS writes the report of a run against a deployment in AWS, from
// MeasureClient's measurements. The figures that need the functions' logs
// are named as needing CloudWatch, not given.
func RenderAWS(w io.Writer, h Header, ms []Measurements) error {
	var b strings.Builder
	fmt.Fprintf(&b, "# Load report on AWS\n\n")
	fmt.Fprintf(&b, "Generated by `%s` at %s from commit `%s`, against %s. The run regenerates this file; `docs/load/README.md` says what each figure is measured from. The synthetic agents ran on the machine that ran the suite, so each latency below includes its network path to the deployment.\n\n", h.Command, h.At.UTC().Format(time.RFC3339), h.Commit, h.Machine)
	if h.Lambda != nil {
		fmt.Fprintf(&b, "The account's Lambda concurrency when the run began: %d concurrent executions, %d of them unreserved, which the deployment's functions share with every other function of the account in the Region.\n\n", h.Lambda.Total, h.Lambda.Unreserved)
	} else {
		fmt.Fprintf(&b, "The account's Lambda concurrency wasn't read.\n\n")
	}
	if len(h.Notes) > 0 {
		fmt.Fprintf(&b, "About this run:\n\n")
		for _, n := range h.Notes {
			fmt.Fprintf(&b, "- %s\n", n)
		}
		fmt.Fprintf(&b, "\n")
	}
	fmt.Fprintf(&b, "| Scenario | Jobs | Peak environments | Samples | Duration |\n|---|---:|---:|---:|---:|\n")
	for _, m := range ms {
		sc := m.Scenario
		fmt.Fprintf(&b, "| %s | %d | %d | %d | %s |\n", sc.Name, sc.Jobs, sc.Peak, sc.Samples, sc.To.Sub(sc.From).Round(time.Second))
	}
	for _, m := range ms {
		fmt.Fprintf(&b, "\n## %s\n\n", m.Scenario.Name)
		fmt.Fprintf(&b, "Runnable to reservation, the wait for capacity: %s ms over %d jobs.\n\n", pcts(m.Queued), m.Queued.N)
		fmt.Fprintf(&b, "Needs CloudWatch, which the suite doesn't read: the reservation to the first provisioning request, the streams handler's lag, scheduling passes a minute, the edge's own latency and DynamoDB capacity per operation, and each function's invocations, duration and DynamoDB capacity. The functions' logs hold the lines the local report reads them from.\n\n")
		fmt.Fprintf(&b, "### Edge operations, as the agents saw them\n\n")
		if m.Injected > 0 {
			fmt.Fprintf(&b, "The 5xx column includes the %d requests the fault proxy answered 503 itself, without forwarding them, by its own record, which isn't kept by operation.\n\n", m.Injected)
		}
		fmt.Fprintf(&b, "Requests canceled because the agent was stopped once its environment ended are counted apart, and left out of the latencies and answers.\n\n")
		fmt.Fprintf(&b, "| Operation | Requests | p50 ms | p95 ms | p99 ms | 2xx | 429 | 5xx | Other | No answer | Canceled |\n|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|\n")
		for _, op := range sorted(m.Agents) {
			a := m.Agents[op]
			other := a.Latency.N - a.Answers["2xx"] - a.Answers["429"] - a.Answers["5xx"] - a.Answers["none"]
			fmt.Fprintf(&b, "| `%s` | %d | %.0f | %.0f | %.0f | %d | %d | %d | %d | %d | %d |\n", op, a.Latency.N, a.Latency.P50, a.Latency.P95, a.Latency.P99, a.Answers["2xx"], a.Answers["429"], a.Answers["5xx"], other, a.Answers["none"], a.Canceled)
		}
		fmt.Fprintf(&b, "\n### Calls the suite retried\n\n")
		if len(m.Retries) == 0 {
			fmt.Fprintf(&b, "None.\n")
			continue
		}
		fmt.Fprintf(&b, "| Call | Reason | Retries |\n|---|---|---:|\n")
		keys := slices.SortedFunc(maps.Keys(m.Retries), func(a, b Retried) int {
			if c := strings.Compare(a.Call, b.Call); c != 0 {
				return c
			}
			return strings.Compare(a.Reason, b.Reason)
		})
		for _, k := range keys {
			fmt.Fprintf(&b, "| %s | `%s` | %d |\n", k.Call, k.Reason, m.Retries[k])
		}
	}
	_, err := io.WriteString(w, b.String())
	return err
}

func pcts(s Stats) string {
	if s.N == 0 {
		return "none measured"
	}
	return fmt.Sprintf("p50 %.0f, p95 %.0f, p99 %.0f, max %.0f", s.P50, s.P95, s.P99, s.Max)
}

func nameOr(s, or string) string {
	if s == "" {
		return or
	}
	return s
}

func sorted[V any](m map[string]V) []string {
	keys := slices.Collect(maps.Keys(m))
	sort.Strings(keys)
	return keys
}
