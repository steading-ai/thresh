package items_test

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/testkit"

	"github.com/steading-ai/thresh/internal/adapters/provision"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

// noSecrets is a cluster secrets lister that lists none.
type noSecrets struct{}

func (noSecrets) ClusterKeys(context.Context, string) ([]string, error) { return nil, nil }

func (noSecrets) PipelineKeys(context.Context, string) ([]string, error) { return nil, nil }

func (noSecrets) PipelineScheduleIDs(context.Context, string) ([]string, error) { return nil, nil }

// devFile is the local stack's configuration, relative to this package.
const devFile = "../../../config/dev.yaml"

var _ = Describe("Operator configuration in the table", Label(testsupport.Integration, "config", testsupport.Req(12), testsupport.Req(13)), func() {
	var (
		db    *dynamodb.Client
		table *store.Table
		svc   *config.Service
	)

	// scan is every item of the table, keyed.
	scan := func(ctx context.Context) map[store.Key]store.Item {
		GinkgoHelper()
		out := map[store.Key]store.Item{}
		p := dynamodb.NewScanPaginator(db, &dynamodb.ScanInput{TableName: aws.String(table.Name()), ConsistentRead: aws.Bool(true)})
		for p.HasMorePages() {
			page, err := p.NextPage(ctx)
			Expect(err).NotTo(HaveOccurred())
			for _, it := range page.Items {
				k, err := store.KeyOf(it)
				Expect(err).NotTo(HaveOccurred())
				out[k] = it
			}
		}
		return out
	}

	BeforeEach(func(ctx SpecContext) {
		e := stack.Use(ctx)
		db = dynamodb.NewFromConfig(aws.Config{
			Region:      devstack.Region,
			Credentials: credentials.NewStaticCredentialsProvider(devstack.AccessKeyID, devstack.SecretAccessKey, ""),
		}, func(o *dynamodb.Options) { o.BaseEndpoint = aws.String(e.DynamoDB) })
		def := defs.Thresh
		def.Name = testkit.RunName("thresh-config")
		_, err := provision.EnsureTable(ctx, db, def)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx SpecContext) {
			_, err := db.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: aws.String(def.Name)})
			Expect(err).NotTo(HaveOccurred())
		})
		table = store.New(db, def.Name)
		svc = &config.Service{Store: items.Config{Table: table}}
	})

	It("loads the local stack's file into a fresh table, and loading it again changes no item", func(ctx SpecContext) {
		f, err := config.Load(devFile)
		Expect(err).NotTo(HaveOccurred())
		Expect(svc.Seed(ctx, f)).To(Succeed())
		first := scan(ctx)

		Expect(svc.Seed(ctx, f)).To(Succeed())
		Expect(scan(ctx)).To(Equal(first), "the same items at the same versions, and no more")

		c, err := items.Config{Table: table}.ClusterNamed(ctx, "default")
		Expect(err).NotTo(HaveOccurred())
		// The listings read an index, which lags the seed's writes.
		Eventually(func(g Gomega) {
			g.Expect(svc.Clusters(ctx)).To(HaveLen(1))
			g.Expect(svc.Queues(ctx, c.ID)).To(And(HaveLen(4), ContainElement(And(HaveField("Key", "synthetic"), HaveField("Template.Backend", "synthetic")))))
			g.Expect(svc.Pipelines(ctx)).To(HaveLen(3))
		}).WithTimeout(10 * time.Second).Should(Succeed())
		g, err := svc.GlobalLimits(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(g.Environments).To(Equal(10))

		By("every limit being held by its scope's capacity counter, for the reservation to check")
		global, err := items.GlobalCapacity(ctx, table)
		Expect(err).NotTo(HaveOccurred())
		Expect(global.Limit).To(Equal(10))
		q, err := items.Config{Table: table}.QueueKeyed(ctx, c.ID, "default")
		Expect(err).NotTo(HaveOccurred())
		counter := first[items.QueueCapacityKey(q.ID)]
		Expect(counter).To(HaveKeyWithValue("limit", &types.AttributeValueMemberN{Value: "10"}))
		Expect(counter).To(HaveKeyWithValue("in_use", &types.AttributeValueMemberN{Value: "0"}))
		hello, err := items.Config{Table: table}.PipelineSlugged(ctx, "hello")
		Expect(err).NotTo(HaveOccurred())
		Expect(first[items.PipelineCapacityKey(hello.ID)]).NotTo(HaveKey("limit"), "a pipeline with no limit has an unlimited counter")
	})

	It("lets one of ten concurrent updates of a queue from the same version through, and refuses the rest with a version conflict", func(ctx SpecContext) {
		c, err := svc.CreateCluster(ctx, config.Cluster{Name: "default"}, nil)
		Expect(err).NotTo(HaveOccurred())
		q, err := svc.CreateQueue(ctx, config.Queue{ClusterID: c.ID, Key: "linux", Template: config.Template{
			Image: "agent", Resources: config.Resources{MilliCPU: 1000, MemoryMiB: 1024, Arch: "arm64"},
		}}, nil)
		Expect(err).NotTo(HaveOccurred())

		const writers = 10
		errs := make([]error, writers)
		var wg sync.WaitGroup
		for i := range writers {
			wg.Go(func() {
				u := q
				u.Limit = config.Limit(i + 1)
				_, errs[i] = svc.UpdateQueue(ctx, u, nil)
			})
		}
		wg.Wait()
		won := 0
		for _, err := range errs {
			if err == nil {
				won++
				continue
			}
			Expect(err).To(MatchError(config.ErrStale))
		}
		Expect(won).To(Equal(1))

		now, err := svc.Queue(ctx, q.ID)
		Expect(err).NotTo(HaveOccurred())
		Expect(now.Version).To(Equal(q.Version.Next()))
		counter := scan(ctx)[items.QueueCapacityKey(q.ID)]
		Expect(counter).To(HaveKeyWithValue("limit", &types.AttributeValueMemberN{Value: strconv.Itoa(int(now.Limit))}), "the counter holds the winner's limit")
	})

	Describe("deletes", Label(testsupport.Req(30), testsupport.Req(31)), func() {
		t := config.Template{Image: "agent", Resources: config.Resources{MilliCPU: 1000, MemoryMiB: 1024, Arch: "arm64"}}
		var (
			c config.Cluster
			q config.Queue
			p config.Pipeline
		)
		BeforeEach(func(ctx SpecContext) {
			svc.Secrets, svc.Schedules = noSecrets{}, noSecrets{}
			var err error
			c, err = svc.CreateCluster(ctx, config.Cluster{Name: "default"}, nil)
			Expect(err).NotTo(HaveOccurred())
			q, err = svc.CreateQueue(ctx, config.Queue{ClusterID: c.ID, Key: "linux", Default: true, Template: t, Limit: 2}, nil)
			Expect(err).NotTo(HaveOccurred())
			p, err = svc.CreatePipeline(ctx, config.Pipeline{ClusterID: c.ID, Slug: "web", Repository: "r", DefaultBranch: "main"}, nil)
			Expect(err).NotTo(HaveOccurred())
		})
		refs := func(err error) []string {
			GinkgoHelper()
			var ref *config.ReferencedError
			Expect(errors.As(err, &ref)).To(BeTrue(), "a refusal for references: %v", err)
			return ref.References
		}
		put := func(ctx context.Context, v items.Keyed) {
			GinkgoHelper()
			it, err := items.Encode(v)
			Expect(err).NotTo(HaveOccurred())
			Expect(table.Write(ctx, new(store.Tx).Put(it, expression.ConditionBuilder{}))).To(Succeed())
		}
		add := func(ctx context.Context, k store.Key, attr string, n int) {
			GinkgoHelper()
			Expect(table.Write(ctx, new(store.Tx).Update(k, expression.Add(expression.Name(attr), expression.Value(n)), expression.ConditionBuilder{}))).To(Succeed())
		}

		It("refuses a cluster with a queue and a pipeline, and once both are deleted deletes it, leaving no item behind", func(ctx SpecContext) {
			Expect(refs(svc.DeleteCluster(ctx, c.ID, nil))).NotTo(BeEmpty(), "refused by its children's count, even before the index lists them")
			Eventually(func() []string { return refs(svc.DeleteCluster(ctx, c.ID, nil)) }).Should(Equal([]string{"queue linux", "pipeline web"}))
			Expect(svc.DeleteQueue(ctx, q.ID, nil)).To(Succeed())
			Expect(svc.DeletePipeline(ctx, p.ID, nil)).To(Succeed())
			Expect(svc.DeleteCluster(ctx, c.ID, nil)).To(Succeed())
			Expect(scan(ctx)).To(BeEmpty(), "every entity, guard and counter")

			_, err := svc.CreateCluster(ctx, config.Cluster{Name: "default"}, nil)
			Expect(err).NotTo(HaveOccurred(), "its name is free again")
		})

		It("refuses a queue whose environment hasn't ended, naming the job it holds, and one with runnable jobs", func(ctx SpecContext) {
			add(ctx, items.QueueCapacityKey(q.ID), "in_use", 1)
			put(ctx, items.Environment{ID: "e1", JobID: "j1", QueueID: q.ID, State: state.EnvBound, Version: state.First, LivePK: items.LivePK("e1"), ReconciledAt: items.Time(time.Now())})
			add(ctx, items.ShareKey(q.ID, p.ID), "runnable", 2)
			Expect(refs(svc.DeleteQueue(ctx, q.ID, nil))).To(ContainElement("2 runnable jobs of pipeline "+p.ID), "refused by its counts, even before the index lists the environment")
			// The environment's job comes from the live_envs index, which
			// lists it eventually.
			Eventually(func() []string { return refs(svc.DeleteQueue(ctx, q.ID, nil)) }).Should(Equal([]string{
				"1 environment that hasn't ended, holding job j1",
				"2 runnable jobs of pipeline " + p.ID,
			}))
			Expect(svc.Queue(ctx, q.ID)).To(Equal(q))
		})

		It("refuses a queue delete as stale when a job became runnable in it after it was read", func(ctx SpecContext) {
			add(ctx, items.ShareKey(q.ID, p.ID), "runnable", 0)
			cfg := items.Config{Table: table}
			u, err := cfg.QueueUse(ctx, q.ID)
			Expect(err).NotTo(HaveOccurred())
			add(ctx, items.ShareKey(q.ID, p.ID), "runnable", 1)
			Expect(cfg.DeleteQueue(ctx, u, nil)).To(MatchError(config.ErrStale))
			Expect(svc.Queue(ctx, q.ID)).To(Equal(q))
		})

		It("refuses a pipeline with a build that hasn't ended, and as stale one that took a build after it was read", func(ctx SpecContext) {
			cfg := items.Config{Table: table}
			u, err := cfg.PipelineUse(ctx, p.ID)
			Expect(err).NotTo(HaveOccurred())
			put(ctx, items.Build{ID: "b1", PipelineID: p.ID, Number: 1, State: state.BuildRunning, Version: state.First})
			// As submit does, the build's number and time, so a build the
			// index doesn't list yet is refused as unlisted, not taken for one
			// retention removed.
			Expect(table.Write(ctx, new(store.Tx).Update(items.PipelineKey(p.ID),
				expression.Add(expression.Name("next_build_number"), expression.Value(1)).
					Set(expression.Name("last_build_at"), expression.Value(items.Time(time.Now()))), expression.ConditionBuilder{}))).To(Succeed())
			Expect(cfg.DeletePipeline(ctx, u, nil)).To(MatchError(config.ErrStale))
			Eventually(func(ctx context.Context) []string { return refs(svc.DeletePipeline(ctx, p.ID, nil)) }).WithContext(ctx).
				Should(Equal([]string{"build #1, which hasn't ended"}), "once the index lists it")
		})

		It("refuses a pipeline whose next build number counts a build the index doesn't list, until retention could have removed it", func(ctx SpecContext) {
			submitted := time.Now()
			Expect(table.Write(ctx, new(store.Tx).Update(items.PipelineKey(p.ID),
				expression.Set(expression.Name("next_build_number"), expression.Value(2)).
					Set(expression.Name("last_build_at"), expression.Value(items.Time(submitted))), expression.ConditionBuilder{}))).To(Succeed())
			Expect(refs(svc.DeletePipeline(ctx, p.ID, nil))).To(Equal([]string{"build #1, which isn't listed yet"}))

			later := &config.Service{Store: items.Config{Table: table, Now: func() time.Time { return submitted.Add(items.IndexLag) }}, Secrets: noSecrets{}, Schedules: noSecrets{}}
			Expect(later.DeletePipeline(ctx, p.ID, nil)).To(Succeed(), "past the index's lag, an unlisted number is a build retention removed")
		})

		DescribeTable("deletes a queue whose pipelines left fair-share items, however many transactions they take",
			func(ctx SpecContext, n int) {
				for i := range n {
					add(ctx, items.ShareKey(q.ID, fmt.Sprint("p", i)), "runnable", 0)
				}
				Expect(svc.DeleteQueue(ctx, q.ID, nil)).To(Succeed())
				shares, err := table.Range(ctx, items.SharePartition(q.ID), "PIPELINE#")
				Expect(err).NotTo(HaveOccurred())
				Expect(shares).To(BeEmpty())
			},
			Entry("90, in the queue's own", 90), Entry("91", 91), Entry("99", 99), Entry("150", 150), Entry("200", 200),
		)

		It("keeps a queue whose fair-share item counts an environment", func(ctx SpecContext) {
			for i := range 95 {
				add(ctx, items.ShareKey(q.ID, fmt.Sprint("p", i)), "runnable", 0)
			}
			add(ctx, items.ShareKey(q.ID, "p0"), "envs", 1)
			Expect(svc.DeleteQueue(ctx, q.ID, nil)).To(MatchError(config.ErrStale))
			Expect(svc.Queue(ctx, q.ID)).To(Equal(q))
		})

		It("counts a cluster's children through concurrent creates", func(ctx SpecContext) {
			var wg sync.WaitGroup
			for i := range 8 {
				wg.Go(func() {
					defer GinkgoRecover()
					_, err := svc.CreateQueue(ctx, config.Queue{ClusterID: c.ID, Key: fmt.Sprint("q", i), Template: t}, nil)
					Expect(err).NotTo(HaveOccurred())
				})
			}
			wg.Wait()
			it, err := table.Get(ctx, items.ClusterKey(c.ID), true)
			Expect(err).NotTo(HaveOccurred())
			cl, err := items.Decode[items.Cluster](it)
			Expect(err).NotTo(HaveOccurred())
			Expect(cl.Children).To(Equal(10), "linux, web and the eight")
			Expect(cl.Counted).To(BeTrue())
		})
	})

	It("refuses a pipeline that names a cluster that doesn't exist as not found, and writes nothing", func(ctx SpecContext) {
		_, err := svc.CreatePipeline(ctx, config.Pipeline{ClusterID: "missing", Slug: "web", Repository: "r", DefaultBranch: "main"}, nil)
		Expect(err).To(MatchError(config.ErrNotFound))
		Expect(scan(ctx)).To(BeEmpty())
	})

	It("refuses a queue key already taken in its cluster, and a second default queue, writing nothing", func(ctx SpecContext) {
		c, err := svc.CreateCluster(ctx, config.Cluster{Name: "default"}, nil)
		Expect(err).NotTo(HaveOccurred())
		t := config.Template{Image: "agent", Resources: config.Resources{MilliCPU: 1000, MemoryMiB: 1024, Arch: "arm64"}}
		_, err = svc.CreateQueue(ctx, config.Queue{ClusterID: c.ID, Key: "linux", Default: true, Template: t}, nil)
		Expect(err).NotTo(HaveOccurred())
		before := scan(ctx)

		_, err = svc.CreateQueue(ctx, config.Queue{ClusterID: c.ID, Key: "linux", Template: t}, nil)
		Expect(err).To(MatchError(config.ErrExists))
		_, err = svc.CreateQueue(ctx, config.Queue{ClusterID: c.ID, Key: "mac", Default: true, Template: t}, nil)
		Expect(err).To(MatchError(config.ErrExists))
		_, err = svc.CreateCluster(ctx, config.Cluster{Name: "default"}, nil)
		Expect(err).To(MatchError(config.ErrExists))
		Expect(scan(ctx)).To(Equal(before))

		other, err := svc.CreateCluster(ctx, config.Cluster{Name: "other"}, nil)
		Expect(err).NotTo(HaveOccurred())
		_, err = svc.CreateQueue(ctx, config.Queue{ClusterID: other.ID, Key: "linux", Template: t}, nil)
		Expect(err).NotTo(HaveOccurred(), "a key is unique within its cluster only")
	})
	It("keeps the operator's global limits when the reactor starts with its own default", func(ctx SpecContext) {
		Expect(items.EnsureGlobalCapacity(ctx, table, 10)).To(Succeed())
		global, err := items.GlobalCapacity(ctx, table)
		Expect(err).NotTo(HaveOccurred())
		Expect(global.Limit).To(Equal(10), "with no operator limits, the default applies")

		g, err := svc.SetGlobalLimits(ctx, config.GlobalLimits{Environments: 20, SpendingMicros: new(int64(5))}, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(items.EnsureGlobalCapacity(ctx, table, 10)).To(Succeed())
		Expect(svc.GlobalLimits(ctx)).To(Equal(g))
		global, err = items.GlobalCapacity(ctx, table)
		Expect(err).NotTo(HaveOccurred())
		Expect(global.Limit).To(Equal(20))

		By("updating at the current version, and refusing the old one")
		g.Environments = 30
		g2, err := svc.SetGlobalLimits(ctx, g, nil)
		Expect(err).NotTo(HaveOccurred())
		_, err = svc.SetGlobalLimits(ctx, g, nil)
		Expect(err).To(MatchError(config.ErrStale))
		Expect(svc.GlobalLimits(ctx)).To(Equal(g2))
	})

	It("moves a cluster's name guard when it is renamed, and refuses a name another cluster has", func(ctx SpecContext) {
		a, err := svc.CreateCluster(ctx, config.Cluster{Name: "a"}, nil)
		Expect(err).NotTo(HaveOccurred())
		_, err = svc.CreateCluster(ctx, config.Cluster{Name: "b"}, nil)
		Expect(err).NotTo(HaveOccurred())

		a.Name = "b"
		_, err = svc.UpdateCluster(ctx, a, nil)
		Expect(err).To(MatchError(config.ErrExists))
		a.Name = "c"
		a, err = svc.UpdateCluster(ctx, a, nil)
		Expect(err).NotTo(HaveOccurred())

		cfg := items.Config{Table: table}
		Expect(cfg.ClusterNamed(ctx, "c")).To(Equal(a))
		_, err = cfg.ClusterNamed(ctx, "a")
		Expect(err).To(MatchError(config.ErrNotFound))
		_, err = svc.CreateCluster(ctx, config.Cluster{Name: "a"}, nil)
		Expect(err).NotTo(HaveOccurred(), "the old name is free again")
	})

	It("moves a cluster's default queue, and refuses a second default", func(ctx SpecContext) {
		c, err := svc.CreateCluster(ctx, config.Cluster{Name: "default"}, nil)
		Expect(err).NotTo(HaveOccurred())
		t := config.Template{Image: "agent", Resources: config.Resources{MilliCPU: 1000, MemoryMiB: 1024, Arch: "arm64"}}
		a, err := svc.CreateQueue(ctx, config.Queue{ClusterID: c.ID, Key: "a", Default: true, Template: t}, nil)
		Expect(err).NotTo(HaveOccurred())
		b, err := svc.CreateQueue(ctx, config.Queue{ClusterID: c.ID, Key: "b", Template: t}, nil)
		Expect(err).NotTo(HaveOccurred())

		b.Default = true
		_, err = svc.UpdateQueue(ctx, b, nil)
		Expect(err).To(MatchError(config.ErrExists))
		a.Default = false
		_, err = svc.UpdateQueue(ctx, a, nil)
		Expect(err).NotTo(HaveOccurred())
		_, err = svc.UpdateQueue(ctx, b, nil)
		Expect(err).NotTo(HaveOccurred())
		cl, err := items.Decode[items.Cluster](scan(ctx)[items.ClusterKey(c.ID)])
		Expect(err).NotTo(HaveOccurred())
		Expect(cl.DefaultQueue).To(Equal(b.ID))
	})

	It("keeps a queue's template tags, changes them, and removes them", func(ctx SpecContext) {
		c, err := svc.CreateCluster(ctx, config.Cluster{Name: "default"}, nil)
		Expect(err).NotTo(HaveOccurred())
		t := config.Template{Image: "agent", Resources: config.Resources{MilliCPU: 1000, MemoryMiB: 1024, Arch: "arm64"}, Tags: map[string]string{"os": "linux"}}
		q, err := svc.CreateQueue(ctx, config.Queue{ClusterID: c.ID, Key: "linux", Template: t}, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(svc.Queue(ctx, q.ID)).To(HaveField("Template.Tags", Equal(map[string]string{"os": "linux"})))

		q.Template.Tags = map[string]string{"os": "linux", "gpu": "a10"}
		q, err = svc.UpdateQueue(ctx, q, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(svc.Queue(ctx, q.ID)).To(HaveField("Template.Tags", Equal(map[string]string{"os": "linux", "gpu": "a10"})))

		q.Template.Tags = nil
		_, err = svc.UpdateQueue(ctx, q, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(svc.Queue(ctx, q.ID)).To(HaveField("Template.Tags", BeEmpty()))
	})

	It("keeps descriptions and a pipeline's name and steps, changes them, and removes them", func(ctx SpecContext) {
		c, err := svc.CreateCluster(ctx, config.Cluster{Name: "default", Description: "first"}, nil)
		Expect(err).NotTo(HaveOccurred())
		t := config.Template{Image: "agent", Resources: config.Resources{MilliCPU: 1000, MemoryMiB: 1024, Arch: "arm64"}}
		q, err := svc.CreateQueue(ctx, config.Queue{ClusterID: c.ID, Key: "linux", Description: "first", Template: t}, nil)
		Expect(err).NotTo(HaveOccurred())
		p, err := svc.CreatePipeline(ctx, config.Pipeline{
			ClusterID: c.ID, Slug: "web", Name: "Web", Steps: "steps: []\n", Repository: "git://git/fixture.git", DefaultBranch: "main",
		}, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(svc.Cluster(ctx, c.ID)).To(Equal(c))
		Expect(svc.Queue(ctx, q.ID)).To(Equal(q))
		Expect(svc.Pipeline(ctx, p.ID)).To(Equal(p))

		c.Description, q.Description, p.Name, p.Steps = "second", "second", "Website", "steps:\n  - command: make\n"
		c, err = svc.UpdateCluster(ctx, c, nil)
		Expect(err).NotTo(HaveOccurred())
		q, err = svc.UpdateQueue(ctx, q, nil)
		Expect(err).NotTo(HaveOccurred())
		p, err = svc.UpdatePipeline(ctx, p, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(svc.Cluster(ctx, c.ID)).To(Equal(c))
		Expect(svc.Queue(ctx, q.ID)).To(Equal(q))
		Expect(svc.Pipeline(ctx, p.ID)).To(Equal(p))

		c.Description, q.Description, p.Name, p.Steps = "", "", "", ""
		_, err = svc.UpdateCluster(ctx, c, nil)
		Expect(err).NotTo(HaveOccurred())
		_, err = svc.UpdateQueue(ctx, q, nil)
		Expect(err).NotTo(HaveOccurred())
		_, err = svc.UpdatePipeline(ctx, p, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(svc.Cluster(ctx, c.ID)).To(HaveField("Description", BeEmpty()))
		Expect(svc.Queue(ctx, q.ID)).To(HaveField("Description", BeEmpty()))
		Expect(svc.Pipeline(ctx, p.ID)).To(And(HaveField("Name", BeEmpty()), HaveField("Steps", BeEmpty())))
	})

	It("writes a capacity counter only when its limit changes", func(ctx SpecContext) {
		c, err := svc.CreateCluster(ctx, config.Cluster{Name: "default"}, nil)
		Expect(err).NotTo(HaveOccurred())
		t := config.Template{Image: "agent", Resources: config.Resources{MilliCPU: 1000, MemoryMiB: 1024, Arch: "arm64"}}
		q, err := svc.CreateQueue(ctx, config.Queue{ClusterID: c.ID, Key: "linux", Template: t, Limit: 4}, nil)
		Expect(err).NotTo(HaveOccurred())
		p, err := svc.CreatePipeline(ctx, config.Pipeline{ClusterID: c.ID, Slug: "web", Repository: "r", DefaultBranch: "main", Limit: 2}, nil)
		Expect(err).NotTo(HaveOccurred())

		// A reservation's increment stands in for the counter changing
		// apart from the configuration.
		_, err = table.Update(ctx, items.QueueCapacityKey(q.ID), expression.Set(expression.Name("in_use"), expression.Value(3)), expression.ConditionBuilder{})
		Expect(err).NotTo(HaveOccurred())
		before := scan(ctx)[items.QueueCapacityKey(q.ID)]
		q.Template.Image = "agent:2"
		q, err = svc.UpdateQueue(ctx, q, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(scan(ctx)[items.QueueCapacityKey(q.ID)]).To(Equal(before))

		q.Limit = 0
		_, err = svc.UpdateQueue(ctx, q, nil)
		Expect(err).NotTo(HaveOccurred())
		after := scan(ctx)[items.QueueCapacityKey(q.ID)]
		Expect(after).NotTo(HaveKey("limit"))
		Expect(after).To(HaveKeyWithValue("in_use", &types.AttributeValueMemberN{Value: "3"}), "the count in use is kept")

		stalePipeline := p
		p.Limit = 5
		p.OIDCAudiences = []string{"sts.amazonaws.com", "https://vault.example"}
		p.SkipQueuedBranchBuilds, p.SkipQueuedBranchBuildsFilter = true, "!main"
		p.CancelRunningBranchBuilds, p.CancelRunningBranchBuildsFilter = true, "feature/*"
		p, err = svc.UpdatePipeline(ctx, p, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(scan(ctx)[items.PipelineCapacityKey(p.ID)]).To(HaveKeyWithValue("limit", &types.AttributeValueMemberN{Value: "5"}))
		stalePipeline.Repository = "other"
		_, err = svc.UpdatePipeline(ctx, stalePipeline, nil)
		Expect(err).To(MatchError(config.ErrStale))
		Expect(svc.Pipeline(ctx, p.ID)).To(Equal(p))
	})
})
