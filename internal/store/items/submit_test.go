package items_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/testkit"

	"github.com/steading-ai/workshop/idempotency"

	"github.com/steading-ai/thresh/internal/adapters/blobs"
	"github.com/steading-ai/thresh/internal/adapters/provision"
	"github.com/steading-ai/thresh/internal/devstack"

	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/ids"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/domain/targeting"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/pipeline"
	"github.com/steading-ai/thresh/internal/pipeline/dag"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/store/items/itemstest"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

var _ = Describe("Submitted builds in the table", Ordered, Label(testsupport.Integration, testsupport.Req(30), testsupport.Op("pipeline.upload")), func() {
	var (
		table *store.Table
		u     *build.Submitter
	)

	BeforeAll(func(ctx SpecContext) {
		e := stack.Use(ctx)
		db := dynamodb.NewFromConfig(aws.Config{
			Region:      devstack.Region,
			Credentials: credentials.NewStaticCredentialsProvider(devstack.AccessKeyID, devstack.SecretAccessKey, ""),
		}, func(o *dynamodb.Options) { o.BaseEndpoint = aws.String(e.DynamoDB) })
		def := defs.Thresh
		def.Name = testkit.RunName("thresh-submit")
		_, err := provision.EnsureTable(ctx, db, def)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx SpecContext) {
			_, err := db.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: aws.String(def.Name)})
			Expect(err).NotTo(HaveOccurred())
		})
		table = store.New(db, def.Name)
		f, err := config.Parse([]byte(`
global: {environments: 10, spending_micros: 1000000}
clusters:
  - name: default
    queues:
      - {key: default, default: true, image: agent, milli_cpu: 1000, memory_mib: 1024, disk_mib: 1024, arch: arm64}
pipelines:
  - {slug: hello, cluster: default, repository: git://git/fixture.git, default_branch: main}
`))
		Expect(err).NotTo(HaveOccurred())
		Expect((&config.Service{Store: items.Config{Table: table}}).Seed(ctx, f)).To(Succeed())
		// Placement reads a cluster's queues from the by_parent index,
		// which is eventually consistent: wait until it shows the queue.
		Eventually(func(g Gomega) {
			p, err := items.Config{Table: table}.PipelineSlugged(ctx, "hello")
			g.Expect(err).NotTo(HaveOccurred())
			qs, err := items.Config{Table: table}.Queues(ctx, p.ClusterID)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(qs).NotTo(BeEmpty())
		}).WithContext(ctx).WithTimeout(10 * time.Second).Should(Succeed())
		u = &build.Submitter{Store: items.Submissions{Table: table}, NewID: func() string { return ids.ULID(time.Now()) }}
	})

	get := func(ctx SpecContext, key store.Key) store.Item {
		GinkgoHelper()
		it, err := table.Get(ctx, key, true)
		Expect(err).NotTo(HaveOccurred())
		return it
	}

	It("writes a build of two command steps, scheduled, with its graph, steps and two pending jobs, numbered in turn", func(ctx SpecContext) {
		yaml := "steps:\n  - command: echo one\n  - command: echo two\n"
		out, err := u.Submit(ctx, build.Submission{PipelineSlug: "hello", Commit: "HEAD", Branch: "main", YAML: yaml})
		Expect(err).NotTo(HaveOccurred())
		b, err := items.Decode[items.Build](get(ctx, items.BuildKey(out.BuildID)))
		Expect(err).NotTo(HaveOccurred())
		Expect(b.State).To(Equal(state.BuildScheduled))
		Expect(b.Number).To(Equal(uint64(1)))
		Expect(out.JobIDs).To(HaveLen(2))
		for _, id := range out.JobIDs {
			j, err := items.Decode[items.Job](get(ctx, items.JobKey(id)))
			Expect(err).NotTo(HaveOccurred())
			Expect(j.State).To(Equal(state.JobPending))
			Expect(j.BuildID).To(Equal(out.BuildID))
			Expect(j.QueueID).NotTo(BeEmpty())
			get(ctx, items.StepKey(out.BuildID, j.StepID))
		}
		get(ctx, items.BuildGraphKey(out.BuildID))

		again, err := u.Submit(ctx, build.Submission{PipelineSlug: "hello", YAML: yaml})
		Expect(err).NotTo(HaveOccurred())
		b, err = items.Decode[items.Build](get(ctx, items.BuildKey(again.BuildID)))
		Expect(err).NotTo(HaveOccurred())
		Expect(b.Number).To(Equal(uint64(2)))
	})

	It("records each step's retry attribute in the graph, where the build's evaluation reads it", Label(testsupport.Req(21)), func(ctx SpecContext) {
		yaml := "steps:\n  - command: x\n    retry:\n      automatic:\n        - exit_status: 255\n          limit: 1\n      manual:\n        allowed: false\n  - command: y\n"
		out, err := u.Submit(ctx, build.Submission{PipelineSlug: "hello", Commit: "HEAD", Branch: "main", YAML: yaml})
		Expect(err).NotTo(HaveOccurred())
		snap, err := items.Builds{Table: table}.Snapshot(ctx, out.BuildID)
		Expect(err).NotTo(HaveOccurred())
		Expect(snap.Retry).To(Equal(map[dag.ID]*pipeline.Retry{0: {
			Automatic: []pipeline.AutomaticRetry{{ExitStatus: pipeline.ExitStatus{Codes: []int{255}}, Signal: pipeline.Match{Any: true}, SignalReason: pipeline.Match{Any: true}, Limit: 1}},
			Manual:    &pipeline.ManualRetry{},
		}}))
	})

	It("queues a grouped step's job in its group, and a retry of it in the same place", Label(testsupport.Req(15)), func(ctx SpecContext) {
		yaml := "steps:\n  - command: deploy\n    concurrency: 1\n    concurrency_group: prod/deploy\n    concurrency_method: eager\n  - command: test\n"
		out, err := u.Submit(ctx, build.Submission{PipelineSlug: "hello", Commit: "HEAD", Branch: "main", YAML: yaml})
		Expect(err).NotTo(HaveOccurred())
		j, err := items.Decode[items.Job](get(ctx, items.JobKey(out.JobIDs[0])))
		Expect(err).NotTo(HaveOccurred())
		Expect([]any{j.ConcurrencyGroup, j.ConcurrencyLimit, j.ConcurrencyMethod}).To(Equal([]any{"prod/deploy", 1, pipeline.MethodEager}))
		Expect(j.LimitedPK).To(Equal(items.LimitedPartition("prod/deploy")))
		Expect(j.LimitedSK).To(Equal(j.ScheduledAt + "#" + items.N10(j.UploadOrder) + "#" + j.ID))
		other, err := items.Decode[items.Job](get(ctx, items.JobKey(out.JobIDs[1])))
		Expect(err).NotTo(HaveOccurred())
		Expect(other.ConcurrencyGroup).To(BeEmpty())
		Expect(other.LimitedPK).To(BeEmpty())

		builds := items.Builds{Table: table}
		snap, err := builds.Snapshot(ctx, out.BuildID)
		Expect(err).NotTo(HaveOccurred())
		Expect(snap.Limited).To(Equal(map[dag.ID]bool{0: true}))

		retry := ids.ULID(time.Now())
		Expect(builds.Write(ctx, build.Plan{
			BuildID: out.BuildID, Build: state.Versioned[state.BuildState]{State: snap.State, Version: snap.Version},
			GraphVersion: snap.GraphVersion, State: snap.State,
			Retries: []build.Retry{{Node: 0, Of: snap.Jobs[0][0], ID: retry, Rule: -1}},
		})).To(Succeed())
		r, err := items.Decode[items.Job](get(ctx, items.JobKey(retry)))
		Expect(err).NotTo(HaveOccurred())
		Expect([]any{r.ConcurrencyGroup, r.ConcurrencyLimit, r.ConcurrencyMethod, r.ScheduledAt}).To(Equal([]any{"prod/deploy", 1, pipeline.MethodEager, j.ScheduledAt}))
		Expect(r.LimitedPK).To(Equal(j.LimitedPK))
		Expect(r.LimitedSK).To(Equal(j.ScheduledAt + "#" + items.N10(j.UploadOrder) + "#" + retry))
	})

	Describe("a retry, placed against the queues as they are now", Label(testsupport.Req(14), testsupport.Req(21)), func() {
		var (
			svc     *config.Service
			cluster config.Cluster
		)

		BeforeEach(func(ctx SpecContext) {
			svc = &config.Service{Store: items.Config{Table: table}}
			cs, err := svc.Clusters(ctx)
			Expect(err).NotTo(HaveOccurred())
			Expect(cs).To(HaveLen(1))
			cluster = cs[0]
		})

		// retry submits yaml, then retries its one job as a manual retry
		// does, and returns that job and the retry.
		retry := func(ctx SpecContext, yaml string, between func(items.Job)) (items.Job, items.Job) {
			GinkgoHelper()
			out, err := u.Submit(ctx, build.Submission{PipelineSlug: "hello", Commit: "HEAD", Branch: "main", YAML: yaml})
			Expect(err).NotTo(HaveOccurred())
			j, err := items.Decode[items.Job](get(ctx, items.JobKey(out.JobIDs[0])))
			Expect(err).NotTo(HaveOccurred())
			between(j)
			builds := items.Builds{Table: table}
			snap, err := builds.Snapshot(ctx, out.BuildID)
			Expect(err).NotTo(HaveOccurred())
			id := ids.ULID(time.Now())
			Expect(builds.Write(ctx, build.Plan{
				BuildID: out.BuildID, Build: state.Versioned[state.BuildState]{State: snap.State, Version: snap.Version},
				GraphVersion: snap.GraphVersion, State: snap.State,
				Retries: []build.Retry{{Node: 0, Of: snap.Jobs[0][0], ID: id, Rule: -1}},
			})).To(Succeed())
			r, err := items.Decode[items.Job](get(ctx, items.JobKey(id)))
			Expect(err).NotTo(HaveOccurred())
			return j, r
		}

		marked := func(ctx SpecContext, jobID string) bool {
			GinkgoHelper()
			_, err := table.Get(ctx, items.UnplacedJobKey(cluster.ID, jobID), true)
			if errors.Is(err, store.ErrNotFound) {
				return false
			}
			Expect(err).NotTo(HaveOccurred())
			return true
		}

		It("waits, with its reason and an unplaced marker, when its job's queue was removed", func(ctx SpecContext) {
			q, err := svc.CreateQueue(ctx, config.Queue{ClusterID: cluster.ID, Key: "retired", Template: config.Template{Image: "agent", Resources: config.Resources{MilliCPU: 1000, MemoryMiB: 1024, DiskMiB: 1024, Arch: "arm64"}}}, nil)
			Expect(err).NotTo(HaveOccurred())
			j, r := retry(ctx, "steps: [{command: deploy, agents: {queue: retired}}]", func(items.Job) {
				Expect(svc.DeleteQueue(ctx, q.ID, nil)).To(Succeed())
			})
			Expect(j.QueueID).To(Equal(q.ID))
			Expect(r.QueueID).To(BeEmpty())
			Expect(r.WaitReason).To(ContainSubstring(`has no queue "retired"`))
			Expect(r.Agents).To(Equal(j.Agents))
			Expect(marked(ctx, r.ID)).To(BeTrue())
		})

		It("is placed on a queue its job's rules now match, though its job waited", func(ctx SpecContext) {
			j, r := retry(ctx, "steps: [{command: deploy, agents: {queue: later}}]", func(j items.Job) {
				Expect(j.WaitReason).NotTo(BeEmpty())
				_, err := svc.CreateQueue(ctx, config.Queue{ClusterID: cluster.ID, Key: "later", Template: config.Template{Image: "agent", Resources: config.Resources{MilliCPU: 1000, MemoryMiB: 1024, DiskMiB: 1024, Arch: "arm64"}}}, nil)
				Expect(err).NotTo(HaveOccurred())
			})
			later, err := items.Config{Table: table}.QueueKeyed(ctx, cluster.ID, "later")
			Expect(err).NotTo(HaveOccurred())
			Expect(j.QueueID).To(BeEmpty())
			Expect(r.QueueID).To(Equal(later.ID))
			Expect(r.WaitReason).To(BeEmpty())
			Expect(marked(ctx, r.ID)).To(BeFalse())
		})

		It("stays on its job's queue while it still matches", func(ctx SpecContext) {
			j, r := retry(ctx, "steps: [{command: deploy}]", func(items.Job) {})
			Expect(j.QueueID).NotTo(BeEmpty())
			Expect(r.QueueID).To(Equal(j.QueueID))
			Expect(marked(ctx, r.ID)).To(BeFalse())
		})
	})

	It("writes nothing when any item of the build can't be written, as one transaction", func(ctx SpecContext) {
		// IDs are drawn as: the build, then each step's step and job.
		prefix, n := testkit.RunName("id"), 0
		id := func(i int) string { return fmt.Sprintf("%s-%d", prefix, i) }
		clash := &build.Submitter{Store: items.Submissions{Table: table}, NewID: func() string { n++; return id(n) }}
		existing, err := items.Encode(items.Job{ID: id(5), BuildID: "other", StepID: "s", Attempt: 1, State: state.JobPending, Version: state.First})
		Expect(err).NotTo(HaveOccurred())
		Expect(table.Create(ctx, existing)).To(Succeed())

		before, err := items.Config{Table: table}.PipelineSlugged(ctx, "hello")
		Expect(err).NotTo(HaveOccurred())
		pipelineNumber := func() uint64 {
			p, err := items.Decode[items.Pipeline](get(ctx, items.PipelineKey(before.ID)))
			Expect(err).NotTo(HaveOccurred())
			return p.NextBuildNumber
		}
		next := pipelineNumber()
		_, err = clash.Submit(ctx, build.Submission{PipelineSlug: "hello", YAML: "steps:\n  - command: a\n  - command: b\n"})
		Expect(err).To(HaveOccurred())
		Expect(pipelineNumber()).To(Equal(next), "the pipeline's build number, untaken")
		for _, key := range []store.Key{items.BuildKey(id(1)), items.StepKey(id(1), id(2)), items.JobKey(id(3)), items.BuildGraphKey(id(1))} {
			_, err := table.Get(ctx, key, true)
			Expect(errors.Is(err, store.ErrNotFound)).To(BeTrue(), "%s", key)
		}
	})

	It("stores a definition past 300 KB in its steps' items, which each hold their own step", func(ctx SpecContext) {
		yaml := "steps:\n"
		for i := range 3 {
			yaml += fmt.Sprintf("  - {key: s%d, command: %s}\n", i, strings.Repeat("x", 120<<10))
		}
		Expect(len(yaml)).To(BeNumerically(">", 300<<10))
		out, err := u.Submit(ctx, build.Submission{PipelineSlug: "hello", Branch: "main", YAML: yaml})
		Expect(err).NotTo(HaveOccurred())
		b := get(ctx, items.BuildKey(out.BuildID))
		Expect(b).NotTo(HaveKey("steps"), "the build item holds no definition")
		for i, id := range out.JobIDs {
			j, err := items.Decode[items.Job](get(ctx, items.JobKey(id)))
			Expect(err).NotTo(HaveOccurred())
			st, err := items.Decode[items.Step](get(ctx, items.StepKey(out.BuildID, j.StepID)))
			Expect(err).NotTo(HaveOccurred())
			var def pipeline.Step
			Expect(json.Unmarshal([]byte(st.Definition), &def)).To(Succeed())
			Expect(def.Key).To(Equal(fmt.Sprintf("s%d", i)))
			Expect(def.Command.Command).To(HaveLen(120 << 10))
		}
	})

	It("keeps a new build's graph in the bucket when its item can't hold it, and reads it back", func(ctx SpecContext) {
		e := stack.Use(ctx)
		bucket := blobs.Bucket{API: provision.NewClients(e.Provision(), devstack.Credentials()).S3, Name: defs.Store.Name}
		p, err := items.Config{Table: table}.PipelineSlugged(ctx, "hello")
		Expect(err).NotTo(HaveOccurred())
		steps := make([]dag.Step, 250)
		for i := range steps {
			steps[i] = dag.Step{Kind: dag.Command, Path: fmt.Sprintf("steps[%d]%s", i, strings.Repeat(".", 2<<10))}
		}
		g, err := dag.New(steps, nil)
		Expect(err).NotTo(HaveOccurred())
		created, _ := state.Build.Create()
		scheduled, _, err := state.Build.Apply(created, state.BuildSchedule)
		Expect(err).NotTo(HaveOccurred())
		nb := build.NewBuild{ID: ids.ULID(time.Now()), PipelineID: p.ID, CreatedAt: time.Now(), State: scheduled, Graph: g}

		_, err = items.Submissions{Table: table}.Create(ctx, nb, nil)
		Expect(err).To(MatchError(items.ErrNoBlobs), "a store with no bucket refuses it before writing anything")
		_, err = table.Get(ctx, items.BuildKey(nb.ID), true)
		Expect(errors.Is(err, store.ErrNotFound)).To(BeTrue())

		_, err = items.Submissions{Table: table, Blobs: bucket}.Create(ctx, nb, nil)
		Expect(err).NotTo(HaveOccurred())
		gi, err := items.Decode[items.BuildGraph](get(ctx, items.BuildGraphKey(nb.ID)))
		Expect(err).NotTo(HaveOccurred())
		Expect(gi.Graph).To(BeEmpty())
		Expect(gi.GraphKey).To(HavePrefix("graphs/" + nb.ID + "/"))
		snap, err := items.Builds{Table: table, Blobs: bucket}.Snapshot(ctx, nb.ID)
		Expect(err).NotTo(HaveOccurred())
		Expect(snap.Graph.Nodes).To(HaveLen(250))
	})

	It("refuses an upload whose graph needs the bucket, with none, before staging any of its jobs", Label(testsupport.Req(30), testsupport.Op("pipeline.upload")), func(ctx SpecContext) {
		out, err := u.Submit(ctx, build.Submission{PipelineSlug: "hello", Branch: "main", YAML: "steps:\n  - command: j\n"})
		Expect(err).NotTo(HaveOccurred())
		uploader := out.JobIDs[0]
		pl, err := items.Config{Table: table}.PipelineSlugged(ctx, "hello")
		Expect(err).NotTo(HaveOccurred())
		snap, err := items.Builds{Table: table}.Snapshot(ctx, out.BuildID)
		Expect(err).NotTo(HaveOccurred())
		up, err := items.Uploads{Table: table}.CreateUpload(ctx, build.Upload{
			JobID: uploader, UUID: "big", BuildID: out.BuildID, Digest: "big", Pipeline: []byte("{}"), State: build.UploadPending, AcceptedAt: time.Now(),
		})
		Expect(err).NotTo(HaveOccurred())
		// The build's one node, then nodes enough to take the graph past
		// GraphInline; the last is the uploaded step's, with a job.
		steps := []dag.Step{{Kind: dag.Command, Path: "steps[0]"}}
		for i := range 200 {
			steps = append(steps, dag.Step{Kind: dag.Command, Path: fmt.Sprintf("upload[%d]%s", i, strings.Repeat(".", 2<<10))})
		}
		g, err := dag.New(steps, nil)
		Expect(err).NotTo(HaveOccurred())
		staged := build.Staged(up, 1)[0]
		initial, _ := state.Job.Create()
		step := &pipeline.Step{Kind: pipeline.KindCommand, Command: &pipeline.Command{Command: "uploaded"}}
		err = items.Uploads{Table: table}.ApplyUpload(ctx, build.AppliedUpload{
			Upload: up, PipelineID: pl.ID, Graph: g, GraphVersion: snap.GraphVersion, ScheduledAt: time.Now(),
			Steps: []build.NewStep{{ID: staged.StepID, Step: step}},
			Jobs:  []build.NewJob{{ID: staged.JobID, StepID: staged.StepID, Node: dag.ID(len(steps) - 1), State: initial, UploadOrder: 2}},
		})
		Expect(err).To(MatchError(items.ErrNoBlobs))
		Expect(err).To(MatchError(build.ErrUploadTooLarge), "which the upload's apply rejects, naming the limit")
		Expect(err.Error()).To(ContainSubstring(fmt.Sprintf("with no store bucket Thresh stores at most %d", items.GraphInline)))
		for _, key := range []store.Key{items.JobKey(staged.JobID), items.StepKey(out.BuildID, staged.StepID)} {
			_, err := table.Get(ctx, key, true)
			Expect(err).To(MatchError(store.ErrNotFound), "%s was staged", key)
		}
		got, err := items.Uploads{Table: table}.Upload(ctx, uploader, "big")
		Expect(err).NotTo(HaveOccurred())
		Expect(got.Staged).To(BeZero(), "the upload records no staged job")
		after, err := items.Builds{Table: table}.Snapshot(ctx, out.BuildID)
		Expect(err).NotTo(HaveOccurred())
		Expect(after.GraphVersion).To(Equal(snap.GraphVersion), "the graph is unchanged")
	})

	It("tags for expiry the graph object an upload replaced and one a lost write put, never the one the item names", Label(testsupport.Req(30)), func(ctx SpecContext) {
		e := stack.Use(ctx)
		client := provision.NewClients(e.Provision(), devstack.Credentials()).S3
		bucket := blobs.Bucket{API: client, Name: defs.Store.Name}
		Expect(defs.Store.Expiry).To(ContainElement(defs.RetiredGraphs))
		retired := func(key string) bool {
			GinkgoHelper()
			out, err := client.GetObjectTagging(ctx, &s3.GetObjectTaggingInput{Bucket: aws.String(bucket.Name), Key: aws.String(key)})
			Expect(err).NotTo(HaveOccurred())
			for _, t := range out.TagSet {
				if aws.ToString(t.Key) == defs.RetiredGraphs.TagKey && aws.ToString(t.Value) == defs.RetiredGraphs.TagValue {
					return true
				}
			}
			return false
		}
		big := func(n int) *dag.Graph {
			GinkgoHelper()
			steps := make([]dag.Step, n)
			for i := range steps {
				steps[i] = dag.Step{Kind: dag.Command, Path: fmt.Sprintf("steps[%d]%s", i, strings.Repeat(".", 2<<10))}
			}
			g, err := dag.New(steps, nil)
			Expect(err).NotTo(HaveOccurred())
			return g
		}
		graphKey := func(id string) (string, state.Version) {
			GinkgoHelper()
			gi, err := items.Decode[items.BuildGraph](get(ctx, items.BuildGraphKey(id)))
			Expect(err).NotTo(HaveOccurred())
			return gi.GraphKey, gi.Version
		}
		p, err := items.Config{Table: table}.PipelineSlugged(ctx, "hello")
		Expect(err).NotTo(HaveOccurred())
		created, _ := state.Build.Create()
		scheduled, _, err := state.Build.Apply(created, state.BuildSchedule)
		Expect(err).NotTo(HaveOccurred())
		nb := build.NewBuild{ID: ids.ULID(time.Now()), PipelineID: p.ID, CreatedAt: time.Now(), State: scheduled, Graph: big(200)}
		_, err = items.Submissions{Table: table, Blobs: bucket}.Create(ctx, nb, nil)
		Expect(err).NotTo(HaveOccurred())
		first, v := graphKey(nb.ID)
		Expect(first).NotTo(BeEmpty())

		jobID := ids.ULID(time.Now())
		_, err = items.Uploads{Table: table}.CreateUpload(ctx, build.Upload{
			JobID: jobID, UUID: "u", BuildID: nb.ID, Digest: "u", Pipeline: []byte("{}"), State: build.UploadPending, AcceptedAt: time.Now(),
		})
		Expect(err).NotTo(HaveOccurred())
		apply := func(s items.Uploads, at state.Version, g *dag.Graph) error {
			return s.ApplyUpload(ctx, build.AppliedUpload{Upload: build.Upload{JobID: jobID, UUID: "u", BuildID: nb.ID}, PipelineID: p.ID, Graph: g, GraphVersion: at, ScheduledAt: time.Now()})
		}
		// The first apply loses its race to a write that moves the
		// graph's version and not its graph, as an evaluation's does.
		bumped := false
		bump := func(ctx context.Context) error {
			if bumped {
				return nil
			}
			bumped = true
			_, err := table.Update(ctx, items.BuildGraphKey(nb.ID), expression.Add(expression.Name("version"), expression.Value(1)), expression.ConditionBuilder{})
			return err
		}
		racing := items.UploadsBeforeCommit(table, bump)
		racing.Blobs = bucket
		next := big(201)
		Expect(apply(racing, v, next)).To(MatchError(build.ErrStale))
		encoded, err := json.Marshal(next)
		Expect(err).NotTo(HaveOccurred())
		lost := items.GraphObjectKey(nb.ID, v.Next(), sha256.Sum256(encoded))
		Expect(retired(lost)).To(BeTrue(), "the lost write's object, at a version the item has taken")
		Expect(retired(first)).To(BeFalse(), "the object the item still names")

		Expect(apply(items.Uploads{Table: table, Blobs: bucket}, v.Next(), next)).To(Succeed())
		live, _ := graphKey(nb.ID)
		Expect(live).NotTo(BeElementOf(first, lost))
		Expect(retired(first)).To(BeTrue(), "the object the upload replaced")
		Expect(retired(live)).To(BeFalse(), "the object the item names")
		snap, err := items.Builds{Table: table, Blobs: bucket}.Snapshot(ctx, nb.ID)
		Expect(err).NotTo(HaveOccurred())
		Expect(snap.Graph.Nodes).To(HaveLen(201))
	})

	It("counts a build as activity in its shard from its creation to its end, and again once a retry reopens it", Label(testsupport.Req(17), testsupport.Req(23)), func(ctx SpecContext) {
		p, err := items.Config{Table: table}.PipelineSlugged(ctx, "hello")
		Expect(err).NotTo(HaveOccurred())
		g, err := dag.New([]dag.Step{{Kind: dag.Command, Key: "a"}}, nil)
		Expect(err).NotTo(HaveOccurred())
		created, _ := state.Build.Create()
		scheduled, _, err := state.Build.Apply(created, state.BuildSchedule)
		Expect(err).NotTo(HaveOccurred())
		id := ids.ULID(time.Now())
		count := func() int {
			GinkgoHelper()
			c, err := itemstest.Activity(ctx, table, id)
			Expect(err).NotTo(HaveOccurred())
			return c
		}
		before := count()
		_, err = items.Submissions{Table: table}.Create(ctx, build.NewBuild{ID: id, PipelineID: p.ID, CreatedAt: time.Now(), State: scheduled, Graph: g}, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(count()).To(Equal(before + 1))

		builds := items.Builds{Table: table}
		move := func(to state.BuildState) {
			GinkgoHelper()
			s, err := builds.Snapshot(ctx, id)
			Expect(err).NotTo(HaveOccurred())
			Expect(builds.Write(ctx, build.Plan{
				BuildID: id, Build: state.Versioned[state.BuildState]{State: s.State, Version: s.Version}, GraphVersion: s.GraphVersion, State: to,
			})).To(Succeed())
		}
		move(state.BuildRunning)
		Expect(count()).To(Equal(before+1), "a move between live states counts nothing")
		move(state.BuildFailed)
		Expect(count()).To(Equal(before))
		move(state.BuildRunning)
		Expect(count()).To(Equal(before+1), "a reopened build counts again")
	})

	It("writes the largest submission its bounds allow, every step's job unplaced and its receipt, in one transaction", func(ctx SpecContext) {
		var yaml strings.Builder
		yaml.WriteString("steps:\n")
		for i := range build.MaxSubmittedSteps {
			fmt.Fprintf(&yaml, "  - {command: c%d, agents: {queue: nowhere}}\n", i)
		}
		meta := map[string]string{}
		for i := range 100 - 5 - 3*build.MaxSubmittedSteps {
			meta[fmt.Sprint("k", i)] = "v"
		}
		receipts := store.Receipts{Table: table}
		rcpt := func(build.Created) (idempotency.Write, error) {
			return receipts.ReceiptWrite(idempotency.Key{Principal: "user:ivy", Procedure: "build.create", RequestID: ids.ULID(time.Now())}, [32]byte{1}, []byte("{}"), time.Now().Add(time.Hour))
		}
		out, err := u.Submit(ctx, build.Submission{PipelineSlug: "hello", MetaData: meta, YAML: yaml.String(), Receipt: rcpt})
		Expect(err).NotTo(HaveOccurred())
		Expect(out.JobIDs).To(HaveLen(build.MaxSubmittedSteps))
		meta["one-more"] = "v"
		_, err = u.Submit(ctx, build.Submission{PipelineSlug: "hello", MetaData: meta, YAML: yaml.String(), Receipt: rcpt})
		Expect(err).To(MatchError(build.ErrUnsupported))
	})

	It("ends a build whose plan fills its last transaction, the activity shard's action with it", Label(testsupport.Req(23)), func(ctx SpecContext) {
		p, err := items.Config{Table: table}.PipelineSlugged(ctx, "hello")
		Expect(err).NotTo(HaveOccurred())
		id := ids.ULID(time.Now())
		// 98 jobs leave the last transaction the graph's check, the build's
		// update and no room for the shard's action beside them.
		const n = 98
		for _, v := range []items.Keyed{
			items.Build{ID: id, PipelineID: p.ID, Number: 1, State: state.BuildRunning, Version: state.First},
			items.BuildGraph{BuildID: id, Version: state.First, Graph: "{}"},
		} {
			it, err := items.Encode(v)
			Expect(err).NotTo(HaveOccurred())
			Expect(table.Create(ctx, it)).To(Succeed())
		}
		plan := build.Plan{BuildID: id, Build: state.Versioned[state.BuildState]{State: state.BuildRunning, Version: state.First}, GraphVersion: state.First, State: state.BuildCanceled}
		for i := range n {
			j := fmt.Sprintf("%s-%03d", id, i)
			it, err := items.Encode(items.Job{ID: j, BuildID: id, StepID: "s", Attempt: 1, State: state.JobPending, Version: state.First})
			Expect(err).NotTo(HaveOccurred())
			Expect(table.Create(ctx, it)).To(Succeed())
			plan.Jobs = append(plan.Jobs, build.JobChange{ID: j, From: state.Versioned[state.JobState]{State: state.JobPending, Version: state.First}, To: state.JobCanceled})
		}
		Expect(itemstest.CountActivity(ctx, table, id)).To(Succeed())
		before, err := itemstest.Activity(ctx, table, id)
		Expect(err).NotTo(HaveOccurred())

		Expect(items.Builds{Table: table}.Write(ctx, plan)).To(Succeed())
		Expect(itemstest.Activity(ctx, table, id)).To(Equal(before - 1))
		it, err := table.Get(ctx, items.BuildKey(id), true)
		Expect(err).NotTo(HaveOccurred())
		b, err := items.Decode[items.Build](it)
		Expect(err).NotTo(HaveOccurred())
		Expect(b.State).To(Equal(state.BuildCanceled))
		Expect(b.Version).To(Equal(state.First.Next().Next()), "two transactions")
	})

	It("releases the build's steps when the DAG first evaluates it", func(ctx SpecContext) {
		out, err := u.Submit(ctx, build.Submission{PipelineSlug: "hello", YAML: "steps:\n  - command: a\n  - command: b\n"})
		Expect(err).NotTo(HaveOccurred())
		Expect((&build.Evaluator{Store: items.Builds{Table: table}}).Evaluate(ctx, out.BuildID)).To(Succeed())
		for _, id := range out.JobIDs {
			j, err := items.Decode[items.Job](get(ctx, items.JobKey(id)))
			Expect(err).NotTo(HaveOccurred())
			Expect(j.State).To(Equal(state.JobRunnable))
		}
		b, err := items.Decode[items.Build](get(ctx, items.BuildKey(out.BuildID)))
		Expect(err).NotTo(HaveOccurred())
		Expect(b.State).To(Equal(state.BuildScheduled), "a build runs once one of its jobs does")
	})

	It("applies an upload whose apply went stale under the items it wrote, and removes them when the build ends before an apply commits", Label(testsupport.Req(8), testsupport.Op("pipeline.upload")), func(ctx SpecContext) {
		out, err := u.Submit(ctx, build.Submission{PipelineSlug: "hello", Branch: "main", YAML: "steps:\n  - {key: j, command: j}\n  - wait\n  - {key: last, command: last}\n"})
		Expect(err).NotTo(HaveOccurred())
		jobID := out.JobIDs[0]
		create := func(uuid, pipeline string) build.Upload {
			GinkgoHelper()
			up, err := items.Uploads{Table: table}.CreateUpload(ctx, build.Upload{
				JobID: jobID, UUID: uuid, BuildID: out.BuildID, Digest: uuid, Pipeline: []byte(pipeline),
				State: build.UploadPending, AcceptedAt: time.Now(),
			})
			Expect(err).NotTo(HaveOccurred())
			return up
		}
		// once runs write the first time an apply is about to commit.
		once := func(write func(context.Context) error) func(context.Context) error {
			done := false
			return func(ctx context.Context) error {
				if done {
					return nil
				}
				done = true
				return write(ctx)
			}
		}
		bump := func(ctx context.Context) error {
			_, err := table.Update(ctx, items.BuildGraphKey(out.BuildID), expression.Add(expression.Name("version"), expression.Value(1)), expression.ConditionBuilder{})
			return err
		}

		up := create("u1", `{"steps":[{"key":"x","command":"x"},{"key":"y","command":"y"}]}`)
		apply := &build.Uploads{Store: items.UploadsBeforeCommit(table, once(bump))}
		Expect(apply.Apply(ctx, jobID, "u1")).To(Succeed())
		got, err := items.Uploads{Table: table}.Upload(ctx, jobID, "u1")
		Expect(err).NotTo(HaveOccurred())
		Expect(got.State).To(Equal(build.UploadApplied))
		Expect(got.Staged).To(Equal(2))
		snap, err := items.Builds{Table: table}.Snapshot(ctx, out.BuildID)
		Expect(err).NotTo(HaveOccurred())
		var uploaded []string
		for _, n := range snap.Graph.Nodes {
			if n.Key == "x" || n.Key == "y" {
				for _, j := range snap.Jobs[n.ID] {
					uploaded = append(uploaded, j.ID)
				}
			}
		}
		var named []string
		for _, sj := range build.Staged(up, 2) {
			named = append(named, sj.JobID)
		}
		Expect(uploaded).To(ConsistOf(named), "the second apply wrote the first one's items")

		up = create("u2", `{"steps":[{"key":"z","command":"z"}]}`)
		// The build ends without its graph moving: only the build's state
		// stops the apply.
		cancel := func(ctx context.Context) error {
			_, err := table.Update(ctx, items.BuildKey(out.BuildID), expression.Set(expression.Name("state"), expression.Value(state.BuildCanceled)), expression.ConditionBuilder{})
			return err
		}
		apply = &build.Uploads{Store: items.UploadsBeforeCommit(table, once(cancel))}
		Expect(apply.Apply(ctx, jobID, "u2")).To(Succeed())
		got, err = items.Uploads{Table: table}.Upload(ctx, jobID, "u2")
		Expect(err).NotTo(HaveOccurred())
		Expect(got.State).To(Equal(build.UploadRejected))
		sj := build.Staged(up, 1)[0]
		_, err = table.Get(ctx, items.JobKey(sj.JobID), true)
		Expect(err).To(MatchError(store.ErrNotFound), "the rejected upload's job is gone")
		_, err = table.Get(ctx, items.StepKey(out.BuildID, sj.StepID), true)
		Expect(err).To(MatchError(store.ErrNotFound), "and its step")
	})

	It("removes a rejected upload's job that targeting placed after the apply wrote it", Label(testsupport.Req(8), testsupport.Op("pipeline.upload")), func(ctx SpecContext) {
		out, err := u.Submit(ctx, build.Submission{PipelineSlug: "hello", Branch: "main", YAML: "steps:\n  - {key: j, command: j}\n"})
		Expect(err).NotTo(HaveOccurred())
		jobID := out.JobIDs[0]
		up, err := items.Uploads{Table: table}.CreateUpload(ctx, build.Upload{
			JobID: jobID, UUID: "u3", BuildID: out.BuildID, Digest: "u3",
			Pipeline: []byte(`{"steps":[{"key":"z","command":"z","agents":{"queue":"nowhere"}}]}`),
			State:    build.UploadPending, AcceptedAt: time.Now(),
		})
		Expect(err).NotTo(HaveOccurred())
		sj := build.Staged(up, 1)[0]
		var clusterID string
		// A queue the job matches appears and targeting places it; then the
		// build ends before the apply commits.
		placeThenCancel := func(ctx context.Context) error {
			it, err := table.Get(ctx, items.JobKey(sj.JobID), true)
			if err != nil {
				return err
			}
			j, err := items.Decode[items.Job](it)
			if err != nil {
				return err
			}
			if j.WaitReason == "" {
				return fmt.Errorf("job %s was placed when staged", j.ID)
			}
			clusterID = j.ClusterID
			if err := (items.Targeting{Table: table}).Place(ctx, j.ClusterID, targeting.Unplaced{JobID: j.ID, Rules: j.Agents, Version: j.Version}, "queue-nowhere"); err != nil {
				return err
			}
			_, err = table.Update(ctx, items.BuildKey(out.BuildID), expression.Set(expression.Name("state"), expression.Value(state.BuildCanceled)), expression.ConditionBuilder{})
			return err
		}
		apply := &build.Uploads{Store: items.UploadsBeforeCommit(table, placeThenCancel)}
		Expect(apply.Apply(ctx, jobID, "u3")).To(Succeed())
		got, err := items.Uploads{Table: table}.Upload(ctx, jobID, "u3")
		Expect(err).NotTo(HaveOccurred())
		Expect(got.State).To(Equal(build.UploadRejected))
		_, err = table.Get(ctx, items.JobKey(sj.JobID), true)
		Expect(err).To(MatchError(store.ErrNotFound), "the placed job is gone")
		_, err = table.Get(ctx, items.StepKey(out.BuildID, sj.StepID), true)
		Expect(err).To(MatchError(store.ErrNotFound), "and its step")
		_, err = table.Get(ctx, items.UnplacedJobKey(clusterID, sj.JobID), true)
		Expect(err).To(MatchError(store.ErrNotFound), "and its marker")
	})
})
