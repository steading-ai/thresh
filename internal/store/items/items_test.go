package items_test

import (
	"regexp"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
)

func s(it store.Item, name string) string {
	GinkgoHelper()
	v, ok := it[name].(*types.AttributeValueMemberS)
	Expect(ok).To(BeTrue(), "%s isn't a string attribute", name)
	return v.Value
}

func keyShape(item string) defs.ItemKey {
	GinkgoHelper()
	for _, k := range defs.Items {
		if k.Item == item {
			return k
		}
	}
	Fail("no item type " + item)
	return defs.ItemKey{}
}

// pattern matches a documented key shape, each `<placeholder>` standing
// for one or more characters other than `#`.
func pattern(shape string) string {
	return "^" + regexp.MustCompile(`<[^>]+>`).ReplaceAllString(regexp.QuoteMeta(shape), "[^#]+") + "$"
}

var _ = Describe("The item codecs", Label(testsupport.Unit, testsupport.Req(9)), func() {
	DescribeTable("key each item as docs/data-model.md does, and list it under its parent",
		func(v items.Keyed, item, pk, sk, parentPK, parentSK string) {
			shape := keyShape(item)
			Expect(pk).To(MatchRegexp(pattern(shape.PartitionKey)))
			Expect(sk).To(MatchRegexp(pattern(shape.SortKey)))
			it, err := items.Encode(v)
			Expect(err).NotTo(HaveOccurred())
			Expect(s(it, "pk")).To(Equal(pk))
			Expect(s(it, "sk")).To(Equal(sk))
			if parentPK == "" {
				Expect(it).NotTo(HaveKey("parent_pk"))
				return
			}
			Expect(s(it, "parent_pk")).To(Equal(parentPK))
			Expect(s(it, "parent_sk")).To(Equal(parentSK))
		},
		Entry("a build", items.Build{ID: "b1", PipelineID: "p1", Number: 42, State: state.BuildScheduled, Version: 1},
			"build", "BUILD#b1", "BUILD", "PIPELINE#p1", "BUILD#0000000042"),
		Entry("a job", items.Job{ID: "j1", BuildID: "b1", StepID: "s1", Attempt: 2, State: state.JobRunnable, Version: 1},
			"job", "JOB#j1", "JOB", "BUILD#b1", "JOB#s1#0000000002"),
		Entry("an environment", items.Environment{ID: "e1", JobID: "j1", State: state.EnvRequested, Version: 1},
			"environment", "ENV#e1", "ENV", "JOB#j1", "ENV#e1"),
		Entry("an agent", items.Agent{ID: "a1", EnvID: "e1", Version: 1},
			"agent registration", "AGENT#a1", "AGENT", "", ""),
		Entry("an environment's credential", items.Credential{Hash: "ab12", Kind: "job", Subject: "j1", EnvID: "e1"},
			"credential", "CRED#ab12", "CRED", "", ""),
		Entry("an environment's credential reference", items.CredentialRef{EnvID: "e1", Kind: "job", Hash: "ab12"},
			"credential reference", "ENV#e1", "CRED#job#ab12", "", ""),
		Entry("an environment's live agent token", items.LiveAgent{EnvID: "e1", Hash: "ab12"},
			"live agent token", "ENV#e1", "LIVE#agent", "", ""),
		Entry("an operator's credential", items.Credential{Hash: "cd34", Kind: "native", Subject: "op"},
			"credential", "CRED#cd34", "CRED", "", ""),
		Entry("a cluster", items.Cluster{ID: "c1", Name: "default", Version: 1},
			"cluster", "CLUSTER#c1", "CLUSTER", "ORG#CLUSTERS", "default"),
		Entry("a cluster's name", items.NameGuard{K: items.ClusterNameKey("default")},
			"cluster name", "ORG", "CLUSTERNAME#default", "", ""),
		Entry("a queue", items.Queue{ID: "q1", ClusterID: "c1", QueueKey: "linux", Version: 1},
			"queue", "QUEUE#q1", "QUEUE", "CLUSTER#c1", "linux"),
		Entry("a queue's key", items.NameGuard{K: items.QueueKeyKey("c1", "linux")},
			"queue key", "CLUSTER#c1", "QUEUEKEY#linux", "", ""),
		Entry("an unplaced job's marker", items.UnplacedJob{ClusterID: "c1", JobID: "j1"},
			"unplaced job", "CLUSTER#c1", "UNPLACED#j1", "", ""),
		Entry("a pipeline", items.Pipeline{ID: "p1", Slug: "web", Version: 1},
			"pipeline", "PIPELINE#p1", "PIPELINE", "ORG#PIPELINES", "web"),
		Entry("a pipeline's slug", items.NameGuard{K: items.PipelineSlugKey("web")},
			"pipeline slug", "ORG", "PIPELINESLUG#web", "", ""),
	)

	It("decodes what it encodes", func() {
		job := items.Job{
			ID: "j1", BuildID: "b1", StepID: "s1", Attempt: 1, State: state.JobProvisioning, Version: 4,
			PipelineID: "p1", QueueID: "q1", Priority: -3, EnvID: "e1", ScheduledAt: items.Time(time.Unix(0, 0)),
			ClusterID: "c1", Agents: map[string]string{"queue": "linux", "docker": ""}, WaitReason: "",
		}
		it, err := items.Encode(job)
		Expect(err).NotTo(HaveOccurred())
		Expect(items.Decode[items.Job](it)).To(Equal(job))
	})

	It("writes n10 and times in the formats keys sort by", func() {
		Expect(items.N10(7)).To(Equal("0000000007"))
		Expect(items.Time(time.Date(2026, 12, 3, 9, 12, 12, 257_400_000, time.FixedZone("x", 3600)))).
			To(Equal("2026-12-03T08:12:12.257Z"))
	})
})
