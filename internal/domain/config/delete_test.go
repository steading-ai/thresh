package config_test

import (
	"context"
	"errors"
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/workshop/idempotency"

	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// references are the references a refusal names, or fails the spec.
func references(err error) []string {
	GinkgoHelper()
	var ref *config.ReferencedError
	Expect(errors.As(err, &ref)).To(BeTrue(), "a refusal for references: %v", err)
	Expect(err).To(MatchError(config.ErrReferenced))
	return ref.References
}

var _ = Describe("deleting configuration", Label(testsupport.Unit, testsupport.Req(30), testsupport.Req(31)), func() {
	var (
		ctx     context.Context
		mem     *memory
		svc     *config.Service
		secrets secretKeys
		sched   scheduleIDs
		c       config.Cluster
		q       config.Queue
		p       config.Pipeline
	)

	BeforeEach(func() {
		testsupport.ForbidNetwork()
		ctx = context.Background()
		mem = newMemory()
		n := 0
		secrets, sched = secretKeys{}, scheduleIDs{}
		svc = &config.Service{Store: mem, Secrets: secrets, Schedules: sched, NewID: func() string { n++; return fmt.Sprintf("id%d", n) }}
		var err error
		c, err = svc.CreateCluster(ctx, config.Cluster{Name: "default"}, nil)
		Expect(err).NotTo(HaveOccurred())
		q, err = svc.CreateQueue(ctx, config.Queue{ClusterID: c.ID, Key: "linux", Template: template}, nil)
		Expect(err).NotTo(HaveOccurred())
		p, err = svc.CreatePipeline(ctx, config.Pipeline{ClusterID: c.ID, Slug: "web", Repository: "r", DefaultBranch: "main"}, nil)
		Expect(err).NotTo(HaveOccurred())
		mem.writes = 0
	})

	It("deletes a queue nothing uses, committing the receipt with it", func() {
		called := 0
		Expect(svc.DeleteQueue(ctx, q.ID, func(struct{}) (idempotency.Write, error) { called++; return nil, nil })).To(Succeed())
		Expect(called).To(Equal(1))
		_, err := svc.Queue(ctx, q.ID)
		Expect(err).To(MatchError(config.ErrNotFound))
	})

	It("refuses a queue with environments that haven't ended, naming the jobs they hold, and writes nothing", func() {
		mem.uses()[q.ID] = use{inUse: 2, executing: 1, jobs: []string{"j1", "j2"}}
		err := svc.DeleteQueue(ctx, q.ID, nil)
		Expect(references(err)).To(Equal([]string{"2 environments that haven't ended, holding job j1, job j2"}))
		mem.uses()[q.ID] = use{inUse: 1, jobs: []string{"j1"}}
		Expect(references(svc.DeleteQueue(ctx, q.ID, nil))).To(Equal([]string{"1 environment that hasn't ended, holding job j1"}))
		Expect(mem.writes).To(BeZero())
	})

	It("refuses a queue with runnable jobs, naming each pipeline's, or executing jobs with no environment counted", func() {
		mem.uses()[q.ID] = use{executing: 1, runnable: map[string]int{"p2": 3, "p1": 1, "p3": 0}}
		Expect(references(svc.DeleteQueue(ctx, q.ID, nil))).To(Equal([]string{
			"1 job executing", "1 runnable job of pipeline p1", "3 runnable jobs of pipeline p2",
		}))
		Expect(mem.writes).To(BeZero())
	})

	It("deletes a pipeline whose builds have all ended", func() {
		Expect(svc.DeletePipeline(ctx, p.ID, nil)).To(Succeed())
		_, err := svc.Pipeline(ctx, p.ID)
		Expect(err).To(MatchError(config.ErrNotFound))
	})

	It("refuses a pipeline with builds that haven't ended, naming ten of them and counting the rest", func() {
		var builds []uint64
		for n := range uint64(12) {
			builds = append(builds, n+1)
		}
		mem.uses()[p.ID] = use{builds: builds, inUse: 1}
		refs := references(svc.DeletePipeline(ctx, p.ID, nil))
		Expect(refs).To(HaveLen(12))
		Expect(refs[0]).To(Equal("build #1, which hasn't ended"))
		Expect(refs[10:]).To(Equal([]string{"2 more", "1 environment that hasn't ended"}))
		Expect(mem.writes).To(BeZero())
	})

	It("refuses a pipeline with a build its index doesn't list yet", func() {
		mem.uses()[p.ID] = use{unlisted: []uint64{3}}
		Expect(references(svc.DeletePipeline(ctx, p.ID, nil))).To(Equal([]string{"build #3, which isn't listed yet"}))
	})

	It("refuses a cluster's delete by a service that can't list its secrets", func() {
		Expect(svc.DeleteQueue(ctx, q.ID, nil)).To(Succeed())
		Expect(svc.DeletePipeline(ctx, p.ID, nil)).To(Succeed())
		svc.Secrets = nil
		Expect(svc.DeleteCluster(ctx, c.ID, nil)).To(MatchError(config.ErrSecretsUnchecked))
		Expect(svc.Cluster(ctx, c.ID)).To(Equal(c))
	})

	It("refuses a pipeline with secrets, and a pipeline's delete by a service that can't list them", Label(testsupport.Req(27)), func() {
		secrets[p.ID] = []string{"DEPLOY_KEY"}
		Expect(references(svc.DeletePipeline(ctx, p.ID, nil))).To(Equal([]string{"secret DEPLOY_KEY"}))
		delete(secrets, p.ID)
		svc.Secrets = nil
		Expect(svc.DeletePipeline(ctx, p.ID, nil)).To(MatchError(config.ErrSecretsUnchecked))
		Expect(mem.writes).To(BeZero())
	})

	It("refuses a pipeline with schedules, and a pipeline's delete by a service that can't list them", Label(testsupport.Req(30)), func() {
		sched[p.ID] = []string{"sc1"}
		Expect(references(svc.DeletePipeline(ctx, p.ID, nil))).To(Equal([]string{"schedule sc1"}))
		delete(sched, p.ID)
		svc.Schedules = nil
		Expect(svc.DeletePipeline(ctx, p.ID, nil)).To(MatchError(config.ErrSchedulesUnchecked))
		Expect(mem.writes).To(BeZero())
	})

	It("refuses a cluster with queues, pipelines or secrets, and deletes it once they are gone", func() {
		secrets[c.ID] = []string{"DEPLOY_KEY"}
		Expect(references(svc.DeleteCluster(ctx, c.ID, nil))).To(Equal([]string{"queue linux", "pipeline web", "secret DEPLOY_KEY"}))
		Expect(mem.writes).To(BeZero())

		Expect(svc.DeleteQueue(ctx, q.ID, nil)).To(Succeed())
		Expect(svc.DeletePipeline(ctx, p.ID, nil)).To(Succeed())
		Expect(references(svc.DeleteCluster(ctx, c.ID, nil))).To(Equal([]string{"secret DEPLOY_KEY"}))
		delete(secrets, c.ID)
		Expect(svc.DeleteCluster(ctx, c.ID, nil)).To(Succeed())
		_, err := svc.Cluster(ctx, c.ID)
		Expect(err).To(MatchError(config.ErrNotFound))
	})

	It("decides a cluster's delete by its children's count, which the index's list can lag", func() {
		lagging := &laggingClusters{memory: mem, use: config.ClusterUse{Cluster: c, Pipelines: []string{"web"}, Counted: true}}
		svc.Store = lagging
		Expect(svc.DeleteCluster(ctx, c.ID, nil)).To(Succeed(), "a pipeline deleted that the index still lists")

		lagging.use = config.ClusterUse{Cluster: c, Queues: []string{"linux"}, Children: 3, Counted: true}
		Expect(references(svc.DeleteCluster(ctx, c.ID, nil))).To(Equal([]string{"queue linux", "2 queues or pipelines not listed yet"}))

		lagging.use = config.ClusterUse{Cluster: c, Queues: []string{"linux"}}
		Expect(references(svc.DeleteCluster(ctx, c.ID, nil))).To(Equal([]string{"queue linux"}), "a cluster created before its children were counted")
	})

	It("refuses an entity that doesn't exist as not found", func() {
		Expect(svc.DeleteQueue(ctx, "nope", nil)).To(MatchError(config.ErrNotFound))
		Expect(svc.DeletePipeline(ctx, "nope", nil)).To(MatchError(config.ErrNotFound))
		Expect(svc.DeleteCluster(ctx, "nope", nil)).To(MatchError(config.ErrNotFound))
	})
})
