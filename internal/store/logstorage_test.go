package store_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

// These specs measure the log chunk items docs/adr/0008-log-storage.md
// chooses, against the Compose stack's DynamoDB emulator, ahead of the
// ingest that builds on them. A chunk is the item LOG#<job>, CHUNK#<n10
// sequence>, put only if absent, so a repeated upload loses.

// chunkItem is one chunk's item.
func chunkItem(job string, seq, offset int, data []byte, expires time.Time) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{
		"pk":         &types.AttributeValueMemberS{Value: "LOG#" + job},
		"sk":         &types.AttributeValueMemberS{Value: fmt.Sprintf("CHUNK#%010d", seq)},
		"offset":     &types.AttributeValueMemberN{Value: strconv.Itoa(offset)},
		"size":       &types.AttributeValueMemberN{Value: strconv.Itoa(len(data))},
		"data":       &types.AttributeValueMemberB{Value: data},
		"expires_at": &types.AttributeValueMemberN{Value: strconv.FormatInt(expires.Unix(), 10)},
	}
}

// putChunk puts a chunk unless its sequence is stored already, and reports
// whether it was.
func putChunk(ctx context.Context, db *dynamodb.Client, item map[string]types.AttributeValue) (duplicate bool, err error) {
	_, err = db.PutItem(ctx, &dynamodb.PutItemInput{
		TableName:           aws.String(defs.Thresh.Name),
		Item:                item,
		ConditionExpression: aws.String("attribute_not_exists(sk)"),
	})
	if _, ok := errors.AsType[*types.ConditionalCheckFailedException](err); ok {
		return true, nil
	}
	return false, err
}

// storedChunk is a chunk as read back.
type storedChunk struct {
	seq, offset int
	data        []byte
}

// readLog returns a job's chunks in sequence order, read consistently.
func readLog(ctx context.Context, db *dynamodb.Client, job string) ([]storedChunk, error) {
	var out []storedChunk
	p := dynamodb.NewQueryPaginator(db, &dynamodb.QueryInput{
		TableName:              aws.String(defs.Thresh.Name),
		KeyConditionExpression: aws.String("pk = :pk AND begins_with(sk, :chunk)"),
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":pk":    &types.AttributeValueMemberS{Value: "LOG#" + job},
			":chunk": &types.AttributeValueMemberS{Value: "CHUNK#"},
		},
		ConsistentRead: aws.Bool(true),
	})
	for p.HasMorePages() {
		page, err := p.NextPage(ctx)
		if err != nil {
			return nil, err
		}
		for _, it := range page.Items {
			seq, _ := strconv.Atoi(strings.TrimPrefix(it["sk"].(*types.AttributeValueMemberS).Value, "CHUNK#"))
			offset, _ := strconv.Atoi(it["offset"].(*types.AttributeValueMemberN).Value)
			out = append(out, storedChunk{seq, offset, it["data"].(*types.AttributeValueMemberB).Value})
		}
	}
	return out, nil
}

func newJob() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func randomBytes(n int) []byte {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return b
}

var _ = Describe("log-storage", func() {
	var db *dynamodb.Client

	BeforeEach(func(ctx SpecContext) {
		e := stack.Use(ctx)
		db = dynamodb.NewFromConfig(aws.Config{
			Region:      devstack.Region,
			Credentials: credentials.NewStaticCredentialsProvider(devstack.AccessKeyID, devstack.SecretAccessKey, ""),
		}, func(o *dynamodb.Options) { o.BaseEndpoint = aws.String(e.DynamoDB) })
	})

	It("keeps each sequence once, the first upload's, and reads a log in sequence order",
		Label(testsupport.Integration, testsupport.Req(10), testsupport.Op("logs.chunk.upload")),
		func(ctx SpecContext) {
			job := newJob()
			expires := time.Now().Add(time.Hour)
			uploads := []struct {
				seq, offset int
				data        string
				repeat      bool
			}{
				{1, 0, "one\n", false},
				{3, 8, "three\n", false},
				{2, 4, "two\n", false},
				{3, 8, "THREE\n", true},
			}
			for _, u := range uploads {
				dup, err := putChunk(ctx, db, chunkItem(job, u.seq, u.offset, []byte(u.data), expires))
				Expect(err).NotTo(HaveOccurred())
				Expect(dup).To(Equal(u.repeat))
			}
			log, err := readLog(ctx, db, job)
			Expect(err).NotTo(HaveOccurred())
			var text strings.Builder
			for _, c := range log {
				text.Write(c.data)
			}
			Expect(text.String()).To(Equal("one\ntwo\nthree\n"))
		})

	It("measures chunk writes at 200 and 1,000 chunks per second, and records them in ADR 0008",
		Label(testsupport.Load, testsupport.Req(10), testsupport.Op("logs.chunk.upload")),
		func(ctx SpecContext) {
			seconds := 60
			if s := os.Getenv("THRESH_LOG_STORAGE_SECONDS"); s != "" {
				n, err := strconv.Atoi(s)
				Expect(err).NotTo(HaveOccurred())
				seconds = n
			}
			var results []measurement
			for _, rate := range []int{200, 1000} {
				m := measure(ctx, db, rate, seconds, chunkBytes)
				GinkgoWriter.Println(m.row())
				Expect(m.errors).To(BeZero(), m.firstError)
				Expect(m.written).To(Equal(rate*seconds), "every chunk is written once")
				Expect(m.duplicates).To(Equal(rate*seconds/100), "every repeat is refused")
				Expect(m.readMismatches).To(BeZero(), "every job reads back as first written, once each, in order")
				results = append(results, m)
			}
			if seconds != 60 {
				Skip("the ADR records only the 60 s run; THRESH_LOG_STORAGE_SECONDS shortens it for trials")
			}
			root, err := devstack.Root()
			Expect(err).NotTo(HaveOccurred())
			Expect(recordMeasurements(filepath.Join(root, "docs", "adr", "0008-log-storage.md"), results, seconds)).To(Succeed())
		}, SpecTimeout(15*time.Minute))
})

// chunkBytes is the stored size the measurement writes: a second of
// typical CI output, compressed (docs/adr/0008-log-storage.md).
const chunkBytes = 2 * 1024

// workers bounds the concurrent writes, as a fleet of edge handlers
// would.
const workers = 128

type measurement struct {
	rate, seconds, chunkBytes   int
	written, duplicates, errors int
	achieved                    float64
	p50, p99, readP50, readP99  time.Duration
	readMismatches              int
	firstError                  string
}

func (m measurement) row() string {
	errs := strconv.Itoa(m.errors)
	if m.firstError != "" {
		errs += " (" + m.firstError + ")"
	}
	return fmt.Sprintf("| %d/s | %.0f/s | %d | %d | %s | %s | %s | %s | %s |",
		m.rate, m.achieved, m.written, m.duplicates, ms(m.p50), ms(m.p99), ms(m.readP50), ms(m.readP99), errs)
}

func ms(d time.Duration) string { return fmt.Sprintf("%.1f ms", float64(d.Microseconds())/1000) }

type upload struct {
	job         string
	seq, offset int
	data        []byte
	due         time.Time
	// repeat sends the chunk again once it is stored, with other bytes,
	// as an agent resends a chunk whose first attempt failed.
	repeat bool
}

// measure writes rate chunks a second for seconds, one chunk a second for
// each of rate jobs, repeating every hundredth upload as an agent's retry
// would, then reads every job back.
func measure(ctx context.Context, db *dynamodb.Client, rate, seconds, size int) measurement {
	GinkgoHelper()
	m := measurement{rate: rate, seconds: seconds, chunkBytes: size}
	jobs := make([]string, rate)
	for i := range jobs {
		jobs[i] = newJob()
	}
	// The emulator removes expired items within a minute; an hour outlasts
	// the run and its read-back.
	expires := time.Now().Add(time.Hour)
	queue := make(chan upload, workers)
	var (
		mu        sync.Mutex
		latencies []time.Duration
		wg        sync.WaitGroup
	)
	for range workers {
		wg.Go(func() {
			for u := range queue {
				dup, err := putChunk(ctx, db, chunkItem(u.job, u.seq, u.offset, u.data, expires))
				// From when the write was due, so time spent queued
				// behind a slow store counts.
				took := time.Since(u.due)
				mu.Lock()
				switch {
				case err != nil:
					m.errors++
					if m.firstError == "" {
						m.firstError = err.Error()
					}
				case dup:
					m.duplicates++
				default:
					m.written++
					latencies = append(latencies, took)
				}
				mu.Unlock()
				if u.repeat && err == nil {
					dup, err := putChunk(ctx, db, chunkItem(u.job, u.seq, u.offset, bytes.Repeat([]byte{'x'}, len(u.data)), expires))
					mu.Lock()
					switch {
					case err != nil:
						m.errors++
					case dup:
						m.duplicates++
					}
					mu.Unlock()
				}
			}
		})
	}
	pad := randomBytes(size)
	total := rate * seconds
	start := time.Now()
	for i := range total {
		due := start.Add(time.Duration(i) * time.Second / time.Duration(rate))
		if wait := time.Until(due); wait > 0 {
			time.Sleep(wait)
		}
		job, seq := jobs[i%rate], i/rate+1
		queue <- upload{job: job, seq: seq, offset: (seq - 1) * size, data: chunkData(job, seq, pad), due: due, repeat: i%100 == 99}
	}
	close(queue)
	wg.Wait()
	m.achieved = float64(m.written) / time.Since(start).Seconds()
	m.p50, m.p99 = percentile(latencies, 50), percentile(latencies, 99)

	var reads []time.Duration
	for _, job := range jobs {
		start := time.Now()
		log, err := readLog(ctx, db, job)
		reads = append(reads, time.Since(start))
		Expect(err).NotTo(HaveOccurred())
		if len(log) != seconds {
			m.readMismatches++
			continue
		}
		for i, c := range log {
			if c.seq != i+1 || c.offset != i*size || !bytes.Equal(c.data, chunkData(job, c.seq, pad)) {
				m.readMismatches++
				break
			}
		}
	}
	m.readP50, m.readP99 = percentile(reads, 50), percentile(reads, 99)
	return m
}

// chunkData is the bytes of a job's chunk: its job and sequence, then pad
// to the chunk's size.
func chunkData(job string, seq int, pad []byte) []byte {
	d := slices.Clone(pad)
	copy(d, fmt.Sprintf("%s/%d/", job, seq))
	return d
}

func percentile(ds []time.Duration, p int) time.Duration {
	if len(ds) == 0 {
		return 0
	}
	s := slices.Clone(ds)
	slices.Sort(s)
	return s[(len(s)-1)*p/100]
}

const (
	beginMark = "<!-- log-storage measurements: written by the load spec in internal/store -->"
	endMark   = "<!-- end of log-storage measurements -->"
)

// recordMeasurements replaces the text between the ADR's markers with the
// results.
func recordMeasurements(path string, results []measurement, seconds int) error {
	doc, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	s := string(doc)
	i, j := strings.Index(s, beginMark), strings.Index(s, endMark)
	if i < 0 || j < i {
		return fmt.Errorf("%s has no measurement markers", path)
	}
	var b strings.Builder
	b.WriteString(beginMark + "\n\n")
	fmt.Fprintf(&b, "Measured %s: %d s at each rate, chunks of %d bytes, %d concurrent writers, one job per chunk a second, every hundredth upload repeated with other bytes. Write latency runs from when a write was due, so time queued behind the store counts. Read latency is one job's whole log, read consistently.\n\n",
		time.Now().UTC().Format("2006-01-02"), seconds, results[0].chunkBytes, workers)
	b.WriteString("| Offered | Achieved | Written | Repeats refused | Write p50 | Write p99 | Read p50 | Read p99 | Errors |\n|---:|---:|---:|---:|---:|---:|---:|---:|---|\n")
	for _, m := range results {
		b.WriteString(m.row() + "\n")
	}
	b.WriteString("\n")
	return os.WriteFile(path, []byte(s[:i]+b.String()+s[j:]), 0o644)
}
