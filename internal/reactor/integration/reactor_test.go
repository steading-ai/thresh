// Package integration_test runs the reactor against the stack: items
// written through the store reach it through the table's stream and the
// streams shim, as the event-source mapping delivers them in AWS.
package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-lambda-go/events"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/dynamodbstreams"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/testkit"

	"github.com/steading-ai/thresh/internal/adapters/provision"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/reactor"
	"github.com/steading-ai/thresh/internal/shim/streams"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

// direct invokes the reactor in process, as the shim invokes the Lambda,
// and counts the deliveries of each job record, by sequence number.
type direct struct {
	r          *reactor.Reactor
	mu         sync.Mutex
	deliveries map[string]int
	failures   int
}

func (d *direct) Invoke(ctx context.Context, payload []byte) ([]byte, error) {
	var ev events.DynamoDBEvent
	if err := json.Unmarshal(payload, &ev); err != nil {
		return nil, err
	}
	d.mu.Lock()
	for _, rec := range ev.Records {
		if strings.HasPrefix(rec.Change.Keys["pk"].String(), "JOB#") {
			d.deliveries[rec.Change.SequenceNumber]++
		}
	}
	d.mu.Unlock()
	resp, err := d.r.Handle(ctx, ev)
	if err != nil {
		return nil, err
	}
	d.mu.Lock()
	d.failures += len(resp.BatchItemFailures)
	d.mu.Unlock()
	return json.Marshal(resp)
}

// Failures counts the records the reactor reported failed.
func (d *direct) Failures() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.failures
}

func (d *direct) Deliveries() map[string]int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return maps.Clone(d.deliveries)
}

// codec gives the reactor the store's stream decoding, as cmd/reactor does.
type codec struct{}

func (codec) Decode(key reactor.Key, image map[string]events.DynamoDBAttributeValue) (reactor.Entity, any, error) {
	entity, v, err := items.DecodeStream(key.PK, key.SK, image)
	return reactor.Entity(entity), v, err
}

var _ = Describe("the reactor's entities", Label(testsupport.Unit, testsupport.Req(20)), func() {
	It("are the names the store's stream decoding gives", func() {
		for e, name := range map[reactor.Entity]string{
			reactor.EntityBuild:       items.EntityBuild,
			reactor.EntityJob:         items.EntityJob,
			reactor.EntityEnvironment: items.EntityEnvironment,
			reactor.EntityAgent:       items.EntityAgent,
			reactor.EntityPipeline:    items.EntityPipeline,
		} {
			Expect(string(e)).To(Equal(name))
		}
	})
})

// streamImage converts an item of string and number attributes into the
// image a stream record carries.
func streamImage(it store.Item) map[string]events.DynamoDBAttributeValue {
	GinkgoHelper()
	out := make(map[string]events.DynamoDBAttributeValue, len(it))
	for name, v := range it {
		switch v := v.(type) {
		case *ddbtypes.AttributeValueMemberS:
			out[name] = events.NewStringAttribute(v.Value)
		case *ddbtypes.AttributeValueMemberN:
			out[name] = events.NewNumberAttribute(v.Value)
		default:
			Fail("streamImage: unexpected attribute " + name)
		}
	}
	return out
}

var _ = Describe("the reactor fed by the table's stream", Ordered, Label(testsupport.Integration, testsupport.Req(20)), func() {
	var (
		db *dynamodb.Client
		st *dynamodbstreams.Client
	)

	BeforeAll(func(ctx SpecContext) {
		endpoints := stack.Use(ctx)
		cfg := aws.Config{
			Region:      devstack.Region,
			Credentials: credentials.NewStaticCredentialsProvider(devstack.AccessKeyID, devstack.SecretAccessKey, ""),
		}
		db = dynamodb.NewFromConfig(cfg, func(o *dynamodb.Options) { o.BaseEndpoint = aws.String(endpoints.DynamoDB) })
		st = dynamodbstreams.NewFromConfig(cfg, func(o *dynamodbstreams.Options) { o.BaseEndpoint = aws.String(endpoints.DynamoDB) })
	})

	// fixture is a per-spec copy of the table, its store, and a reactor
	// with an empty registry the spec fills before starting the shim.
	type fixture struct {
		table     *store.Table
		streamArn string
		registry  *reactor.Registry
		reactor   *reactor.Reactor
		invoker   *direct
	}

	newFixture := func(ctx context.Context) *fixture {
		def := defs.Thresh
		def.Name = testkit.RunName("thresh-reactor")
		_, err := provision.EnsureTable(ctx, db, def)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx context.Context) {
			_, err := db.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: &def.Name})
			Expect(err).NotTo(HaveOccurred())
		})
		out, err := db.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: &def.Name})
		Expect(err).NotTo(HaveOccurred())
		f := &fixture{
			table:     store.New(db, def.Name),
			streamArn: aws.ToString(out.Table.LatestStreamArn),
			registry:  &reactor.Registry{},
		}
		Expect(f.streamArn).NotTo(BeEmpty())
		f.reactor = &reactor.Reactor{Codec: codec{}, Registry: f.registry, Log: slog.New(slog.NewTextHandler(GinkgoWriter, nil))}
		f.invoker = &direct{r: f.reactor, deliveries: map[string]int{}}
		return f
	}

	// start runs the shim with the reactor mapping's settings, against the
	// fixture's stream.
	start := func(ctx context.Context, f *fixture, redeliver bool) {
		cfg := streams.FromMapping(defs.ReactorStream)
		cfg.OnFailureQueueURL = ""
		cfg.RedeliverOnce = redeliver
		shim := streams.New(cfg, f.streamArn, "pk", st, nil, f.invoker, slog.New(slog.NewTextHandler(GinkgoWriter, nil)))
		ctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
		done := make(chan struct{})
		go func() { defer close(done); _ = shim.Run(ctx) }()
		DeferCleanup(func() { cancel(); <-done })
	}

	// writeJob creates a job and moves it through states, one version per
	// state after the first.
	writeJob := func(ctx context.Context, f *fixture, id string, states ...state.JobState) {
		it, err := items.Encode(items.Job{ID: id, BuildID: "b", StepID: "s", Attempt: 1, State: states[0], Version: state.First, PipelineID: "p"})
		Expect(err).NotTo(HaveOccurred())
		Expect(f.table.Create(ctx, it)).To(Succeed())
		for i, s := range states[1:] {
			_, err := f.table.Transition(ctx, items.JobKey(id), state.Version(i+1), func(m *store.Mutation) {
				m.Update = expression.Set(expression.Name("state"), expression.Value(string(s)))
			})
			Expect(err).NotTo(HaveOccurred())
		}
	}

	// applied reads the effect counter of a job.
	applied := func(ctx context.Context, f *fixture, id string) int {
		it, err := f.table.Get(ctx, store.Key{PK: "EFFECT#" + id, SK: "COUNT"}, true)
		if errors.Is(err, store.ErrNotFound) {
			return 0
		}
		Expect(err).NotTo(HaveOccurred())
		n, ok := it["applied"].(*ddbtypes.AttributeValueMemberN)
		Expect(ok).To(BeTrue(), "applied is a number")
		v, err := strconv.Atoi(n.Value)
		Expect(err).NotTo(HaveOccurred())
		return v
	}

	// countOnce registers the effect every spec counts: a marker for the
	// job's version, created only if absent, and a counter, in one
	// transaction, so a redelivery is refused. fail, when set, makes the
	// handler fail a change before writing anything.
	countOnce := func(f *fixture, fail func(reactor.Change) bool) {
		f.registry.Register(reactor.EntityJob, nil, reactor.Conditional(store.Refused, func(ctx context.Context, c reactor.Change) error {
			if fail != nil && fail(c) {
				return errors.New("injected failure")
			}
			id := c.New.(items.Job).ID
			marker := store.Item{
				"pk": &ddbtypes.AttributeValueMemberS{Value: "EFFECT#" + id},
				"sk": &ddbtypes.AttributeValueMemberS{Value: "V#" + items.N10(uint64(c.NewVersion))},
			}
			var tx store.Tx
			tx.Put(marker, expression.AttributeNotExists(expression.Name("pk")))
			tx.Update(store.Key{PK: "EFFECT#" + id, SK: "COUNT"}, expression.Add(expression.Name("applied"), expression.Value(1)), expression.ConditionBuilder{})
			return f.table.Write(ctx, &tx)
		}))
	}

	It("applies each record's effect exactly once when every batch is delivered twice", func(ctx SpecContext) {
		f := newFixture(ctx)
		countOnce(f, nil)
		start(ctx, f, true)
		writeJob(ctx, f, "j1", state.JobPending, state.JobRunnable, state.JobProvisioning)

		Eventually(func() int { return applied(ctx, f, "j1") }).WithTimeout(30 * time.Second).Should(Equal(3))
		Eventually(func() []int { return slices.Collect(maps.Values(f.invoker.Deliveries())) }).
			WithTimeout(30 * time.Second).Should(And(HaveLen(3), HaveEach(BeNumerically(">=", 2))))
		Consistently(func() int { return applied(ctx, f, "j1") }).WithTimeout(3 * time.Second).Should(Equal(3))
		Expect(f.invoker.Failures()).To(BeZero(), "a refused redelivery counts as handled")
	})

	It("redelivers a failed record through the shim until it applies, without repeating the others", func(ctx SpecContext) {
		f := newFixture(ctx)
		var mu sync.Mutex
		failedOnce := false
		countOnce(f, func(c reactor.Change) bool {
			mu.Lock()
			defer mu.Unlock()
			if c.Key.PK == "JOB#j2" && !failedOnce {
				failedOnce = true
				return true
			}
			return false
		})
		start(ctx, f, false)
		for _, id := range []string{"j1", "j2", "j3"} {
			writeJob(ctx, f, id, state.JobPending)
		}

		for _, id := range []string{"j1", "j2", "j3"} {
			Eventually(func() int { return applied(ctx, f, id) }).WithTimeout(30*time.Second).Should(Equal(1), id)
		}
		Expect(f.invoker.Failures()).To(Equal(1))
	})

	It("hands a handler an item's versions in the order they were written", func(ctx SpecContext) {
		f := newFixture(ctx)
		var mu sync.Mutex
		var seen []state.Version
		f.registry.Register(reactor.EntityJob, nil, func(_ context.Context, c reactor.Change) error {
			mu.Lock()
			defer mu.Unlock()
			seen = append(seen, c.NewVersion)
			return nil
		})
		start(ctx, f, false)
		writeJob(ctx, f, "j1", state.JobPending, state.JobRunnable, state.JobProvisioning)

		observed := func() []state.Version {
			mu.Lock()
			defer mu.Unlock()
			return slices.Clone(seen)
		}
		Eventually(observed).WithTimeout(30 * time.Second).Should(Equal([]state.Version{1, 2, 3}))
	})

	It("skips a record older than its target's state without error", func(ctx SpecContext) {
		f := newFixture(ctx)
		target := store.Key{PK: "TARGET#j1", SK: "TARGET"}
		Expect(f.table.Create(ctx, store.Item{
			"pk":   &ddbtypes.AttributeValueMemberS{Value: target.PK},
			"sk":   &ddbtypes.AttributeValueMemberS{Value: target.SK},
			"seen": &ddbtypes.AttributeValueMemberN{Value: "7"},
		})).To(Succeed())
		// The effect moves the target to the change's version only if the
		// target hasn't seen a later one.
		f.registry.Register(reactor.EntityJob, nil, reactor.Conditional(store.Refused, func(ctx context.Context, c reactor.Change) error {
			_, err := f.table.Update(ctx, target,
				expression.Set(expression.Name("seen"), expression.Value(uint64(c.NewVersion))),
				expression.Name("seen").LessThan(expression.Value(uint64(c.NewVersion))))
			return err
		}))

		job, err := items.Encode(items.Job{ID: "j1", State: state.JobRunnable, Version: 5})
		Expect(err).NotTo(HaveOccurred())
		rec := events.DynamoDBEventRecord{EventName: "MODIFY"}
		rec.Change.SequenceNumber = "1"
		rec.Change.Keys = map[string]events.DynamoDBAttributeValue{
			"pk": events.NewStringAttribute("JOB#j1"), "sk": events.NewStringAttribute("JOB"),
		}
		rec.Change.NewImage = streamImage(job)
		rec.Change.NewImage["pk"], rec.Change.NewImage["sk"] = rec.Change.Keys["pk"], rec.Change.Keys["sk"]

		resp, err := f.reactor.Handle(ctx, events.DynamoDBEvent{Records: []events.DynamoDBEventRecord{rec}})
		Expect(err).NotTo(HaveOccurred())
		Expect(resp.BatchItemFailures).To(BeEmpty())
		it, err := f.table.Get(ctx, target, true)
		Expect(err).NotTo(HaveOccurred())
		Expect(it["seen"]).To(Equal(&ddbtypes.AttributeValueMemberN{Value: "7"}))
	})
})
