package main

import "math"

const (
	kib = 1024.0
	gib = kib * kib * kib

	// month is AWS's billing month, 730 hours.
	month = 730 * 3600.0
	day   = 24 * 3600.0
)

// Assumptions are the facts about the workload the model takes as given.
// The ADR states each with its reasoning.
type Assumptions struct {
	ChunksPerJob   float64 // chunks one job's log is cut into
	ItemOverhead   float64 // bytes of key and attributes besides the chunk
	LiveResidence  float64 // seconds a chunk stays in its live store: the expires_at it is written with, plus TTL's lag
	Retention      float64 // seconds a compacted log is kept
	InlineMax      float64 // largest chunk candidate 4 keeps in DynamoDB
	EdgeMemoryGB   float64 // the edge handler's memory
	EdgeSeconds    float64 // the edge handler's duration per chunk
	CompactGB      float64 // the compactor's memory
	CompactSeconds float64 // the compactor's duration per job
	FirehoseObject float64 // bytes per object Firehose delivers to S3
}

// Workload is the model's workload.
var Workload = Assumptions{
	ChunksPerJob:   600,
	ItemOverhead:   200,
	LiveResidence:  7 * day,
	Retention:      30 * day,
	InlineMax:      7 * kib,
	EdgeMemoryGB:   0.25,
	EdgeSeconds:    0.1,
	CompactGB:      0.5,
	CompactSeconds: 2,
	FirehoseObject: 5 * kib * kib,
}

// Load is a sustained upload rate of chunks of one stored size, the gzip
// body as the agent sent it.
type Load struct {
	Rate  float64 // chunks per second
	Bytes float64 // stored bytes per chunk
}

// Charge is one line of a candidate's monthly bill.
type Charge struct {
	Name    string
	Dollars float64
}

// Candidate is a way to store log chunks.
type Candidate struct {
	Name string
	// Bill returns the monthly charges of l under a, besides the edge's,
	// which every candidate pays.
	Bill func(l Load, a Assumptions) []Charge
}

// Candidates are the stores the model compares.
var Candidates = []Candidate{
	{"1. DynamoDB chunk items, compacted to S3", dynamoItems},
	{"2. Firehose to S3, alone", firehose},
	{"3. S3 object per chunk, with a DynamoDB index", s3Objects},
	{"4. DynamoDB up to " + sizeName(Workload.InlineMax) + ", S3 above, compacted to S3", hybrid},
}

func (l Load) chunks() float64 { return l.Rate * month }
func (l Load) jobs(a Assumptions) float64 {
	return l.chunks() / a.ChunksPerJob
}

// gbMonths is the storage, in GB-months, that bytes arriving at rate
// bytes per second occupy when each byte stays for residence seconds.
func gbMonths(rate, residence float64) float64 { return rate * residence / gib }

// wru is the write units one put of an item of the given bytes takes.
func wru(bytes float64) float64 { return math.Ceil(bytes / kib) }

// itemsFor is the DynamoDB items a chunk of the given bytes takes: an item
// holds at most 400 KB.
func itemsFor(bytes, overhead float64) float64 {
	return math.Ceil(bytes / (400*1000 - overhead))
}

// Edge returns the charges every candidate pays to receive the chunks.
func Edge(l Load, a Assumptions) []Charge {
	requests := l.chunks() * math.Ceil(l.Bytes/(512*kib))
	return []Charge{
		{"API Gateway HTTP API requests", tiered(requests, httpRequest)},
		{"Lambda requests", l.chunks() * lambdaRequest},
		{"Lambda duration", l.chunks() * a.EdgeMemoryGB * a.EdgeSeconds * lambdaGBSecond},
	}
}

// compaction is what writing each finished log to one S3 object costs,
// past reading the chunks, and keeping it for the retention period.
func compaction(l Load, a Assumptions) []Charge {
	return []Charge{
		{"S3 PUT, compacted log and its offset table", l.jobs(a) * 2 * s3Put},
		{"Lambda, compactor", l.jobs(a) * (lambdaRequest + a.CompactGB*a.CompactSeconds*lambdaGBSecond)},
		{"S3 storage, compacted logs", tiered(gbMonths(l.Rate*l.Bytes, a.Retention), s3Storage)},
	}
}

func dynamoItems(l Load, a Assumptions) []Charge {
	items := itemsFor(l.Bytes, a.ItemOverhead)
	itemBytes := l.Bytes/items + a.ItemOverhead
	return append([]Charge{
		{"DynamoDB writes, chunk items", l.chunks() * items * wru(itemBytes) * dynamoWRU},
		// A query rounds the bytes it reads, all items together, up to 4 KB.
		{"DynamoDB reads, compaction (eventually consistent)", l.chunks() * items * itemBytes / (4 * kib) / 2 * dynamoRRU},
		{"DynamoDB storage, live chunks", gbMonths(l.Rate*items*itemBytes, a.LiveResidence) * dynamoStorage},
	}, compaction(l, a)...)
}

func firehose(l Load, a Assumptions) []Charge {
	// A record holds at most 1,000 KiB, and is billed in 5 KB steps.
	records := math.Ceil(l.Bytes / (1000 * kib))
	billed := math.Ceil(l.Bytes/records/(5*kib)) * 5 * kib * records
	return []Charge{
		{"Firehose ingestion", tiered(l.chunks()*billed/gib, firehoseIngest)},
		{"S3 PUT, Firehose deliveries", l.chunks() * l.Bytes / a.FirehoseObject * s3Put},
		{"S3 storage, delivered objects", tiered(gbMonths(l.Rate*l.Bytes, a.Retention), s3Storage)},
	}
}

func s3Objects(l Load, a Assumptions) []Charge {
	return append([]Charge{
		{"S3 PUT, chunk objects", l.chunks() * s3Put},
		{"DynamoDB writes, index items", l.chunks() * wru(a.ItemOverhead) * dynamoWRU},
		{"S3 GET, compaction", l.chunks() * s3Get},
		{"DynamoDB reads, compaction", l.chunks() * a.ItemOverhead / (4 * kib) / 2 * dynamoRRU},
		{"S3 storage, live chunk objects", tiered(gbMonths(l.Rate*l.Bytes, a.LiveResidence), s3Storage)},
	}, compaction(l, a)...)
}

func hybrid(l Load, a Assumptions) []Charge {
	if l.Bytes <= a.InlineMax {
		return dynamoItems(l, a)
	}
	return s3Objects(l, a)
}

// Total sums charges.
func Total(cs []Charge) float64 {
	var t float64
	for _, c := range cs {
		t += c.Dollars
	}
	return t
}

// Idle is a candidate's monthly cost with no jobs running: the storage of
// the logs it keeps, retained bytes stored as gigabytes.
func Idle(retainedGB float64) float64 { return tiered(retainedGB, s3Storage) }
