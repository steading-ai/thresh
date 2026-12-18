package config_test

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// devFile is the local stack's configuration, relative to this package.
const devFile = "../../../config/dev.yaml"

var _ = Describe("seeding the configuration from a file", Label(testsupport.Unit, testsupport.Req(12), testsupport.Req(13)), func() {
	var (
		ctx context.Context
		mem *memory
		svc *config.Service
	)

	BeforeEach(func() {
		testsupport.ForbidNetwork()
		ctx = context.Background()
		mem = newMemory()
		svc = &config.Service{Store: mem}
	})

	It("loads the local stack's file: one cluster, four queues, one of them synthetic and one with workload identity, and three pipelines", func() {
		f, err := config.Load(devFile)
		Expect(err).NotTo(HaveOccurred())
		Expect(svc.Seed(ctx, f)).To(Succeed())
		Expect(mem.clusters).To(HaveLen(1))
		Expect(mem.queues).To(HaveLen(4))
		Expect(mem.queues).To(ContainElement(And(HaveField("Key", "synthetic"), HaveField("Template.Backend", "synthetic"))))
		Expect(mem.queues).To(ContainElement(And(HaveField("Key", "deploy"), HaveField("Template.WorkloadIdentity", true))))
		Expect(mem.queues).To(ContainElement(And(HaveField("Key", "default"), HaveField("Template.WorkloadIdentity", false))), "workload identity is opt-in")
		Expect(mem.pipelines).To(HaveLen(3))
		Expect(svc.GlobalLimits(ctx)).To(HaveField("Environments", 10))
	})

	It("reads a spending limit of 0 as one that admits no spending, and an absent one as none", Label(testsupport.Req(18)), func() {
		for yaml, want := range map[string]*int64{"{environments: 1, spending_micros: 0}": new(int64(0)), "{environments: 1}": nil} {
			f, err := config.Parse([]byte("global: " + yaml + "\nclusters: [{name: c, queues: [{key: q, default: true, image: i, milli_cpu: 1000, memory_mib: 512, arch: amd64}]}]\n"))
			Expect(err).NotTo(HaveOccurred())
			Expect(svc.Seed(ctx, f)).To(Succeed())
			g, err := svc.GlobalLimits(ctx)
			Expect(err).NotTo(HaveOccurred())
			Expect(g.SpendingMicros).To(Equal(want), yaml)
		}
	})

	It("reads a pipeline's command step timeouts", Label(testsupport.Req(13)), func() {
		f, err := config.Parse([]byte("global: {environments: 1}\nclusters: [{name: c, queues: [{key: q, default: true, image: i, milli_cpu: 1000, memory_mib: 512, arch: amd64}]}]\n" +
			"pipelines: [{slug: app, cluster: c, repository: r, default_timeout_in_minutes: 10, maximum_timeout_in_minutes: 30}]\n"))
		Expect(err).NotTo(HaveOccurred())
		Expect(svc.Seed(ctx, f)).To(Succeed())
		p, err := svc.Store.PipelineSlugged(ctx, "app")
		Expect(err).NotTo(HaveOccurred())
		Expect([]int{p.DefaultTimeout, p.MaximumTimeout}).To(Equal([]int{10, 30}))
	})

	It("reads a pipeline's OIDC audiences, and updates them when they change", Label(testsupport.Req(26)), func() {
		file := func(audiences string) config.File {
			GinkgoHelper()
			f, err := config.Parse([]byte("global: {environments: 1}\nclusters: [{name: c, queues: [{key: q, default: true, image: i, milli_cpu: 1000, memory_mib: 512, arch: amd64}]}]\n" +
				"pipelines: [{slug: app, cluster: c, repository: r, oidc_audiences: " + audiences + "}]\n"))
			Expect(err).NotTo(HaveOccurred())
			return f
		}
		Expect(svc.Seed(ctx, file("[sts.amazonaws.com]"))).To(Succeed())
		writes := mem.writes
		Expect(svc.Seed(ctx, file("[sts.amazonaws.com]"))).To(Succeed())
		Expect(mem.writes).To(Equal(writes))
		Expect(svc.Seed(ctx, file("[sts.amazonaws.com, https://vault.example]"))).To(Succeed())
		p, err := svc.Store.PipelineSlugged(ctx, "app")
		Expect(err).NotTo(HaveOccurred())
		Expect(p.OIDCAudiences).To(Equal([]string{"sts.amazonaws.com", "https://vault.example"}))
	})

	It("reads a pipeline's intermediate-build settings, and updates them when they change", Label(testsupport.Req(22)), func() {
		file := func(settings string) config.File {
			GinkgoHelper()
			f, err := config.Parse([]byte("global: {environments: 1}\nclusters: [{name: c, queues: [{key: q, default: true, image: i, milli_cpu: 1000, memory_mib: 512, arch: amd64}]}]\n" +
				"pipelines: [{slug: app, cluster: c, repository: r, " + settings + "}]\n"))
			Expect(err).NotTo(HaveOccurred())
			return f
		}
		Expect(svc.Seed(ctx, file("cancel_running_branch_builds: true"))).To(Succeed())
		writes := mem.writes
		Expect(svc.Seed(ctx, file("cancel_running_branch_builds: true"))).To(Succeed())
		Expect(mem.writes).To(Equal(writes))
		Expect(svc.Seed(ctx, file("cancel_running_branch_builds: true, cancel_running_branch_builds_filter: '!main', skip_queued_branch_builds: true, skip_queued_branch_builds_filter: 'feature/*'"))).To(Succeed())
		p, err := svc.Store.PipelineSlugged(ctx, "app")
		Expect(err).NotTo(HaveOccurred())
		Expect([]any{p.CancelRunningBranchBuilds, p.CancelRunningBranchBuildsFilter, p.SkipQueuedBranchBuilds, p.SkipQueuedBranchBuildsFilter}).
			To(Equal([]any{true, "!main", true, "feature/*"}))
	})

	It("writes nothing when the same file is seeded again", func() {
		f, err := config.Load(devFile)
		Expect(err).NotTo(HaveOccurred())
		Expect(svc.Seed(ctx, f)).To(Succeed())
		writes := mem.writes
		Expect(svc.Seed(ctx, f)).To(Succeed())
		Expect(mem.writes).To(Equal(writes))
	})

	It("updates a queue whose tags changed, and only that one", func() {
		f, err := config.Load(devFile)
		Expect(err).NotTo(HaveOccurred())
		Expect(svc.Seed(ctx, f)).To(Succeed())
		writes := mem.writes
		f.Clusters[0].Queues[1].Tags = map[string]string{"size": "huge"}
		Expect(svc.Seed(ctx, f)).To(Succeed())
		Expect(mem.writes).To(Equal(writes + 1))
		Expect(mem.QueueKeyed(ctx, mem.queues[large(mem)].ClusterID, "large")).To(HaveField("Template.Tags", HaveKeyWithValue("size", "huge")))
	})

	It("updates a queue whose workload identity changed", Label(testsupport.Req(28)), func() {
		f, err := config.Load(devFile)
		Expect(err).NotTo(HaveOccurred())
		Expect(svc.Seed(ctx, f)).To(Succeed())
		writes := mem.writes
		f.Clusters[0].Queues[0].WorkloadIdentity = true
		Expect(svc.Seed(ctx, f)).To(Succeed())
		Expect(mem.writes).To(Equal(writes + 1))
		Expect(mem.QueueKeyed(ctx, mem.queues[large(mem)].ClusterID, "default")).To(HaveField("Template.WorkloadIdentity", true))
	})

	It("updates only what changed, and moves a cluster's default queue", func() {
		f, err := config.Load(devFile)
		Expect(err).NotTo(HaveOccurred())
		Expect(svc.Seed(ctx, f)).To(Succeed())
		writes := mem.writes
		f.Clusters[0].Queues[0].Default = false
		f.Clusters[0].Queues[1].Default = true
		Expect(svc.Seed(ctx, f)).To(Succeed())
		Expect(mem.writes).To(Equal(writes + 2))
		large, err := mem.QueueKeyed(ctx, mem.queues[large(mem)].ClusterID, "large")
		Expect(err).NotTo(HaveOccurred())
		Expect(large.Default).To(BeTrue())
	})

	It("replaces the image of every queue on the default backend", func() {
		f, err := config.Load(devFile)
		Expect(err).NotTo(HaveOccurred())
		g := f.WithImage("thresh-agent:built")
		for _, q := range g.Clusters[0].Queues {
			if q.Backend == "" {
				Expect(q.Image).To(Equal("thresh-agent:built"), q.Key)
			} else {
				Expect(q.Image).To(Equal("synthetic"), q.Key)
			}
		}
		Expect(f.Clusters[0].Queues[0].Image).To(Equal("thresh-agent:local"), "the original is unchanged")
	})

	DescribeTable("refuses a file that breaks a rule, naming it",
		func(yaml, says string) {
			_, err := config.Parse([]byte(yaml))
			Expect(err).To(MatchError(ContainSubstring(says)))
		},
		Entry("no global environment limit", `
clusters: [{name: a}]`, "global environment limit"),
		Entry("a queue key twice in one cluster", `
global: {environments: 1}
clusters:
  - name: a
    queues:
      - {key: q, image: i, milli_cpu: 1, memory_mib: 1, arch: arm64}
      - {key: q, image: i, milli_cpu: 1, memory_mib: 1, arch: arm64}`, `queue key "q" appears twice in cluster "a"`),
		Entry("two default queues", `
global: {environments: 1}
clusters:
  - name: a
    queues:
      - {key: p, default: true, image: i, milli_cpu: 1, memory_mib: 1, arch: arm64}
      - {key: q, default: true, image: i, milli_cpu: 1, memory_mib: 1, arch: arm64}`, "2 default queues"),
		Entry("a pipeline naming a missing cluster", `
global: {environments: 1}
clusters: [{name: a}]
pipelines: [{slug: web, cluster: missing, repository: r}]`, `names cluster "missing"`),
		Entry("an unknown key", `
global: {environments: 1, gpus: 4}`, "gpus"),
	)

	It("accepts the same queue key in two clusters", func() {
		_, err := config.Parse([]byte(`
global: {environments: 1}
clusters:
  - name: a
    queues: [{key: q, image: i, milli_cpu: 1, memory_mib: 1, arch: arm64}]
  - name: b
    queues: [{key: q, image: i, milli_cpu: 1, memory_mib: 1, arch: arm64}]`))
		Expect(err).NotTo(HaveOccurred())
	})
})

// large is the ID of the queue keyed large.
func large(m *memory) string {
	for id, q := range m.queues {
		if q.Key == "large" {
			return id
		}
	}
	return ""
}
