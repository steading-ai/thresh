package config_test

import (
	"context"
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("the configuration's use cases", Label(testsupport.Unit, testsupport.Req(12), testsupport.Req(13)), func() {
	var (
		ctx context.Context
		mem *memory
		svc *config.Service
	)

	BeforeEach(func() {
		testsupport.ForbidNetwork()
		ctx = context.Background()
		mem = newMemory()
		n := 0
		svc = &config.Service{Store: mem, NewID: func() string { n++; return fmt.Sprintf("id%d", n) }}
	})

	It("creates a cluster with its queues and pipelines at their first versions", func() {
		c, err := svc.CreateCluster(ctx, config.Cluster{Name: "default"}, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(c.Version).To(Equal(state.First))
		q, err := svc.CreateQueue(ctx, config.Queue{ClusterID: c.ID, Key: "linux", Default: true, Template: template, Limit: 10}, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(q.ID).NotTo(BeEmpty())
		p, err := svc.CreatePipeline(ctx, config.Pipeline{ClusterID: c.ID, Slug: "web", Repository: "r", DefaultBranch: "main"}, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(svc.Pipeline(ctx, p.ID)).To(Equal(p))
		Expect(svc.Queues(ctx, c.ID)).To(ConsistOf(q))
	})

	It("refuses a pipeline that names a cluster that doesn't exist as not found, and writes nothing", func() {
		_, err := svc.CreatePipeline(ctx, config.Pipeline{ClusterID: "missing", Slug: "web", Repository: "r", DefaultBranch: "main"}, nil)
		Expect(err).To(MatchError(config.ErrNotFound))
		Expect(mem.writes).To(BeZero())
	})

	It("refuses an invalid entity before writing anything", func() {
		_, err := svc.CreateQueue(ctx, config.Queue{ClusterID: "c", Key: "linux"}, nil)
		Expect(err).To(MatchError(config.ErrInvalid))
		_, err = svc.SetGlobalLimits(ctx, config.GlobalLimits{}, nil)
		Expect(err).To(MatchError(ContainSubstring("global environment limit")))
		Expect(mem.writes).To(BeZero())
	})

	It("refuses a second default queue for a cluster", func() {
		c, _ := svc.CreateCluster(ctx, config.Cluster{Name: "default"}, nil)
		_, err := svc.CreateQueue(ctx, config.Queue{ClusterID: c.ID, Key: "a", Default: true, Template: template}, nil)
		Expect(err).NotTo(HaveOccurred())
		_, err = svc.CreateQueue(ctx, config.Queue{ClusterID: c.ID, Key: "b", Default: true, Template: template}, nil)
		Expect(err).To(MatchError(config.ErrExists))
	})

	It("updates a queue at its version, and refuses the update computed from an older one", func() {
		c, _ := svc.CreateCluster(ctx, config.Cluster{Name: "default"}, nil)
		q, err := svc.CreateQueue(ctx, config.Queue{ClusterID: c.ID, Key: "linux", Template: template}, nil)
		Expect(err).NotTo(HaveOccurred())
		first := q
		q.Limit = 4
		q, err = svc.UpdateQueue(ctx, q, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(q.Version).To(Equal(state.First.Next()))
		first.Limit = 8
		_, err = svc.UpdateQueue(ctx, first, nil)
		Expect(err).To(MatchError(config.ErrStale))
		Expect(svc.Queue(ctx, q.ID)).To(HaveField("Limit", config.Limit(4)))
	})

	It("refuses to change a queue's cluster or key, or a pipeline's slug", func() {
		c, _ := svc.CreateCluster(ctx, config.Cluster{Name: "default"}, nil)
		q, _ := svc.CreateQueue(ctx, config.Queue{ClusterID: c.ID, Key: "linux", Template: template}, nil)
		q.Key = "mac"
		_, err := svc.UpdateQueue(ctx, q, nil)
		Expect(err).To(MatchError(ContainSubstring("key is \"linux\" and can't change")))
		p, _ := svc.CreatePipeline(ctx, config.Pipeline{ClusterID: c.ID, Slug: "web", Repository: "r", DefaultBranch: "main"}, nil)
		p.Slug = "app"
		_, err = svc.UpdatePipeline(ctx, p, nil)
		Expect(err).To(MatchError(config.ErrInvalid))
	})
})
