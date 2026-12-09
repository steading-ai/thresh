package main

import (
	"fmt"
	"slices"
	"strings"
)

// The model's deployment: E environments, each running one job of D
// seconds, the job ADR 0008's log storage model is sized by.
const (
	E = 1000.0
	D = 600.0
)

// The intervals the edge gives an agent by default, in seconds
// (cmd/edge's settings).
const (
	chunksInterval    = 1.0
	jobStatusInterval = 5.0
	heartbeatInterval = 60.0
)

// AWS limits, each read from the page its footnote in docs/capacity.md
// names, on the date it gives.
const (
	tableUnits         = 40000.0 // read units, and write units, a second per on-demand table
	newTableWrites     = 4000.0  // writes a second a new on-demand table sustains
	newTableReads      = 12000.0 // reads a second a new on-demand table sustains
	partitionWrites    = 1000.0  // write units a second per partition
	txUnitsPerItem     = 2.0     // write units each item of a transaction takes
	lambdaConcurrency  = 1000.0  // concurrent executions an account and region
	invocationsPerEnv  = 10.0    // synchronous invocations a second per execution environment
	apigwRate          = 10000.0 // requests a second an account and region
	fifoPartitionTPS   = 300.0   // transactions a second per API action per FIFO partition
	createScheduleTPS  = 5000.0  // CreateSchedule a second in us-east-1
	deleteScheduleTPS  = 1000.0  // DeleteSchedule a second
	s3PrefixWrites     = 3500.0  // PUT-class requests a second per prefix
	kmsECC             = 1000.0  // ECC requests a second, shared
	stsRate            = 600.0   // STS requests a second, shared
	streamReadersShard = 2.0     // readers a stream shard takes
)

// AWS prices in us-east-1, in dollars, read as above.
const (
	apigwPerRequest   = 1.00 / 1e6
	lambdaPerRequest  = 0.20 / 1e6
	lambdaPerGBSecond = 0.0000133334
	lambdaMemoryGB    = 0.125 // Lambda's default memory, for the functions nothing sizes
	wruPrice          = 0.625 / 1e6
	rruPrice          = 0.125 / 1e6
	sqsStandard       = 0.40 / 1e6
	sqsFIFO           = 0.50 / 1e6
	kmsAsymmetric     = 0.15 / 1e4
	s3Put             = 0.005 / 1000
)

// Thresh's own counts, each from the document or code docs/capacity.md
// cites beside it.
const (
	sqsDeadlinesPerJob   = 3.0  // acquire window, accepted-not-started, teardown grace (ADR 0003)
	schedulesPerJobMin   = 2.0  // job expiry and environment lifetime (ADR 0003)
	schedulesPerJobMax   = 4.0  // and job timeout and build lifetime, at a build a job
	compactionPutsPerJob = 4.0  // create, a part and complete a multipart upload, and the offset table (ADR 0008)
	hotItemWritesPerJob  = 2.0  // the reservation and the release write the global counter (ADR 0005)
	signsPerJob          = 1.0  // the environment's acquisition token (internal/creds)
	sqsRequestsPerSend   = 3.0  // a send, a receive and a delete, at batches of about one
	edgeMemoryGB         = 0.25 // the edge's memory (ADR 0008)
	compactorMemoryGB    = 0.5  // the compactor's memory (ADR 0008)
	compactorSeconds     = 2.0  // a compaction of 600 chunks (ADR 0008)
	hour                 = 3600.0
)

// Model is the workload at E environments of D-second jobs, from a
// scenario's measurements.
type Model struct {
	Sc Scenario
	J  float64 // jobs a second

	// Rates and units per edge operation, by operation.
	Rate, Read, Write, Conc map[string]float64
	Ops                     []string

	// Invocations a second, and units, per function.
	Inv, FRead, FWrite, FConc map[string]float64
	Funcs                     []string

	R, Reads, Writes, Invocations, Concurrency float64
}

// once are the operations an agent makes once a job, or less.
var once = []string{"agent.register", "agent.connect", "job.acquire", "job.start", "job.finish", "agent.disconnect", "dispatch.ping"}

// Build computes the model from sc.
func Build(sc Scenario) (Model, error) {
	m := Model{
		Sc: sc, J: E / D, Rate: map[string]float64{}, Read: map[string]float64{}, Write: map[string]float64{}, Conc: map[string]float64{},
		Inv: map[string]float64{}, FRead: map[string]float64{}, FWrite: map[string]float64{}, FConc: map[string]float64{},
	}
	periodic := map[string]float64{"logs.chunk.upload": 1 / chunksInterval, "job.state": 1 / jobStatusInterval, "agent.heartbeat": 1 / heartbeatInterval}
	n := float64(sc.Jobs)
	for op, every := range periodic {
		m.Rate[op] = E * every
	}
	for _, op := range once {
		m.Rate[op] = float64(sc.Edge[op].Requests) / n * m.J
	}
	for op, rate := range m.Rate {
		o, ok := sc.Edge[op]
		if !ok {
			return m, fmt.Errorf("the report's %s has no %s", sc.Name, op)
		}
		m.Ops = append(m.Ops, op)
		m.Read[op], m.Write[op], m.Conc[op] = rate*o.Read, rate*o.Write, rate*o.P95/1000
		m.R += rate
		m.Reads += m.Read[op]
		m.Writes += m.Write[op]
		m.Concurrency += m.Conc[op]
	}
	slices.SortFunc(m.Ops, func(a, b string) int {
		if c := compareFloat(m.Rate[b], m.Rate[a]); c != 0 {
			return c
		}
		return strings.Compare(a, b)
	})
	// A heartbeat adds a stream record and a heartbeat-loss message, so
	// at most one reactor and one timers invocation each, past the
	// scenario's own heartbeats.
	extra := D/heartbeatInterval - float64(sc.Edge["agent.heartbeat"].Requests)/n
	for _, fn := range []string{"reactor", "scheduler", "timers", "compactor"} {
		f, ok := sc.Funcs[fn]
		if !ok {
			return m, fmt.Errorf("the report's %s has no %s", sc.Name, fn)
		}
		perJob := float64(f.Invocations) / n
		switch fn {
		case "reactor", "timers":
			perJob += extra
		case "compactor":
			perJob = 1 // one compaction each job that ends (ADR 0008)
		}
		m.Funcs = append(m.Funcs, fn)
		m.Inv[fn] = perJob * m.J
		seconds := f.Ms / 1000
		if fn == "compactor" {
			// The scenario's jobs write fewer chunks than the model's.
			seconds = compactorSeconds
		}
		read := f.Read
		if fn == "compactor" {
			// A compaction reads its chunks, so its reads grow with them.
			read *= m.ChunkScale()
		}
		m.FRead[fn], m.FWrite[fn], m.FConc[fn] = m.Inv[fn]*read, m.Inv[fn]*f.Write, m.Inv[fn]*seconds
		m.Invocations += m.Inv[fn]
		m.Reads += m.FRead[fn]
		m.Writes += m.FWrite[fn]
		m.Concurrency += m.FConc[fn]
	}
	m.Invocations += m.R
	return m, nil
}

// ChunkScale is the model's chunks a job over the scenario's.
func (m Model) ChunkScale() float64 {
	perJob := float64(m.Sc.Edge["logs.chunk.upload"].Requests) / float64(m.Sc.Jobs)
	return D * chunksInterval / perJob
}

func compareFloat(a, b float64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// Limit is one row of the headroom table.
type Limit struct {
	// Source is an AWS footnote's name, or a parenthesized link.
	Name, Source string
	Model        string
	Use, Max     float64
	// Scales says what the ratio grows with: "E" or "J".
	Scales string
}

// Limits are the limits the model meets, in the headroom table's order,
// most used first.
func (m Model) Limits() []Limit {
	hot := hotItemWritesPerJob * txUnitsPerItem * m.J
	ls := []Limit{
		{"DynamoDB table, read units", "ddb-quotas", "reads", m.Reads, tableUnits, "E"},
		{"DynamoDB table, write units", "ddb-quotas", "writes", m.Writes, tableUnits, "E"},
		{"A new table's start, reads", "ddb-ondemand", "reads", m.Reads, newTableReads, "E"},
		{"A new table's start, writes", "ddb-ondemand", "writes", m.Writes, newTableWrites, "E"},
		{"API Gateway account rate", "apigw-limits", "edge requests", m.R, apigwRate, "E"},
		{"Lambda synchronous invocations", "lambda-limits", "edge requests", m.R, invocationsPerEnv * lambdaConcurrency, "E"},
		{"Lambda concurrency, every function", "lambda-limits", "concurrency", m.Concurrency, lambdaConcurrency, "E"},
		{"Stream readers a shard", "ddb-quotas", "the reactor's mapping", 1, streamReadersShard, ""},
		{"Global counter's partition, write units", "ddb-partition", "counter writes", hot, partitionWrites, "J"},
		{"`DeleteSchedule`", "scheduler-quotas", "schedules deleted", schedulesPerJobMax * m.J, deleteScheduleTPS, "J"},
		{"STS, at most one `AssumeRole` a job", "sts-quota", "credential fetches", m.J, stsRate, "J"},
		{"KMS ECC requests", "kms-rps", "signs", signsPerJob * m.J, kmsECC, "J"},
		{"Scheduling queue sends, one queue's partition", "sqs-quotas", "scheduler invocations", m.Inv["scheduler"], fifoPartitionTPS, "J"},
		{"`CreateSchedule`", "scheduler-quotas", "schedules created", schedulesPerJobMax * m.J, createScheduleTPS, "J"},
		{"S3 writes a prefix", "s3-perf", "compaction PUTs", compactionPutsPerJob * m.J, s3PrefixWrites, "J"},
		{"One Thresh queue's scheduling passes, one at a time", "([ADR 0003](adr/0003-events-and-deadlines.md))", "seconds of passes a second", m.Inv["scheduler"] * m.Sc.Funcs["scheduler"].Ms / 1000, 1, "J"},
	}
	slices.SortStableFunc(ls, func(a, b Limit) int { return compareFloat(b.Use/b.Max, a.Use/a.Max) })
	return ls
}

// Cost is one row of the running cost table, for 1,000 job-hours.
type Cost struct {
	Item, Quantity, Price string
	Dollars               float64
}

// Costs prices 1,000 job-hours: E environments for an hour.
func (m Model) Costs() []Cost {
	h := hour * 1000 / E
	var edge, others float64
	for _, op := range m.Ops {
		edge += m.Conc[op]
	}
	for _, fn := range m.Funcs {
		if fn != "compactor" {
			others += m.FConc[fn]
		}
	}
	gbs := func(conc, gb float64) (string, float64) {
		return fmt.Sprintf("`%.2f × %.0f × %.3f = %.0f` GB-s", conc, h, gb, conc*h*gb), conc * h * gb
	}
	edgeQ, edgeGBs := gbs(edge, edgeMemoryGB)
	compQ, compGBs := gbs(m.FConc["compactor"], compactorMemoryGB)
	otherQ, otherGBs := gbs(others, lambdaMemoryGB)
	timerSends := E/heartbeatInterval + sqsDeadlinesPerJob*m.J
	return []Cost{
		{"API Gateway HTTP API requests", fmt.Sprintf("`%.0f × %.0f = %s`", m.R, h, millions(m.R*h)), "$1.00 a million, first 300 million[^apigw-price]", m.R * h * apigwPerRequest},
		{"Lambda requests", fmt.Sprintf("`%.0f × %.0f = %s`", m.Invocations, h, millions(m.Invocations*h)), "$0.20 a million, Arm[^lambda-price]", m.Invocations * h * lambdaPerRequest},
		{"Lambda duration, the edge at 256 MB ([ADR 0008](adr/0008-log-storage.md))", edgeQ, "$0.0000133334 a GB-second, Arm[^lambda-price]", edgeGBs * lambdaPerGBSecond},
		{"Lambda duration, the compactor at 512 MB ([ADR 0008](adr/0008-log-storage.md))", compQ, "$0.0000133334 a GB-second, Arm[^lambda-price]", compGBs * lambdaPerGBSecond},
		{"Lambda duration, the reactor, scheduler and timers at 128 MB, Lambda's default[^lambda-memory]", otherQ, "$0.0000133334 a GB-second, Arm[^lambda-price]", otherGBs * lambdaPerGBSecond},
		{"DynamoDB write units", fmt.Sprintf("`%.0f × %.0f = %s`", m.Writes, h, millions(m.Writes*h)), "$0.625 a million[^ddb-price]", m.Writes * h * wruPrice},
		{"DynamoDB read units", fmt.Sprintf("`%.0f × %.0f = %s`", m.Reads, h, millions(m.Reads*h)), "$0.125 a million[^ddb-price]", m.Reads * h * rruPrice},
		{"SQS requests, the timers and compaction queues", fmt.Sprintf("`(%.1f + %.2f) × %.0f × %.0f = %.0f`", timerSends, m.J, sqsRequestsPerSend, h, (timerSends+m.J)*sqsRequestsPerSend*h), "$0.40 a million, standard[^sqs-standard]", (timerSends + m.J) * sqsRequestsPerSend * h * sqsStandard},
		{"SQS requests, the scheduling queue", fmt.Sprintf("`%.2f × %.0f × %.0f = %.0f`", m.Inv["scheduler"], sqsRequestsPerSend, h, m.Inv["scheduler"]*sqsRequestsPerSend*h), "$0.50 a million, FIFO[^sqs-price]", m.Inv["scheduler"] * sqsRequestsPerSend * h * sqsFIFO},
		{"KMS `Sign`", fmt.Sprintf("`%.2f × %.0f = %.0f`", signsPerJob*m.J, h, signsPerJob*m.J*h), "$0.15 for 10,000 asymmetric requests[^kms-price]", signsPerJob * m.J * h * kmsAsymmetric},
		{"S3 PUT-class requests, compaction", fmt.Sprintf("`%.0f × %.2f × %.0f = %.0f`", compactionPutsPerJob, m.J, h, compactionPutsPerJob*m.J*h), "$0.005 for 1,000[^s3-price]", compactionPutsPerJob * m.J * h * s3Put},
	}
}

func millions(v float64) string { return fmt.Sprintf("%.2f million", v/1e6) }
