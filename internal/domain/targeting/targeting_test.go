package targeting_test

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/targeting"
	"github.com/steading-ai/thresh/internal/exec"
	"github.com/steading-ai/thresh/internal/testsupport"
)

func queue(key string, isDefault bool, tags map[string]string) config.Queue {
	return config.Queue{
		ID: "q-" + key, ClusterID: "main", Key: key, Default: isDefault,
		Template: config.Template{Image: "agent@sha256:abc", Resources: config.Resources{MilliCPU: 2000, MemoryMiB: 4096, DiskMiB: 8192, Arch: "arm64"}, Tags: tags},
	}
}

var (
	defaultQ = queue("default", true, map[string]string{"os": "linux"})
	gpu      = queue("gpu", false, map[string]string{"gpu": "a10", "os": "linux"})
	postgres = queue("test", false, map[string]string{"postgres": "1.9.4"})
	main     = targeting.Cluster{ID: "main", Queues: []config.Queue{gpu, defaultQ, postgres}}
)

var _ = Describe("resolving agents rules to a queue", Label(testsupport.Unit, testsupport.Req(14)), func() {
	BeforeEach(testsupport.ForbidNetwork)

	// The rule forms of https://buildkite.com/docs/agent/cli/reference/start#agent-targeting.
	DescribeTable("picks the queue the rules match",
		func(step map[string]string, want config.Queue) {
			Expect(targeting.Resolve(main, step, nil)).To(Equal(want))
		},
		Entry("no rules: the default queue", nil, defaultQ),
		Entry("an exact value", map[string]string{"queue": "test", "postgres": "1.9.4"}, postgres),
		Entry("a * value", map[string]string{"queue": "gpu", "gpu": "*"}, gpu),
		Entry("an omitted value", map[string]string{"queue": "gpu", "gpu": ""}, gpu),
		Entry("several rules, all met", map[string]string{"queue": "gpu", "gpu": "a10", "os": "linux"}, gpu),
		Entry("tags alone, met by the default queue", map[string]string{"os": "linux"}, defaultQ),
		Entry("a * queue: the first queue the rules match", map[string]string{"queue": "*", "gpu": "a10"}, gpu),
		Entry("a * queue: the default first", map[string]string{"queue": "*", "os": "linux"}, defaultQ),
	)

	DescribeTable("refuses rules no queue meets, naming them",
		func(c targeting.Cluster, step map[string]string, want error) {
			_, err := targeting.Resolve(c, step, nil)
			Expect(err).To(MatchError(targeting.ErrUnplaced))
			Expect(err).To(Equal(want))
		},
		Entry("a value that differs", main, map[string]string{"queue": "test", "postgres": "2.0"},
			&targeting.NoMatchingQueue{Rules: targeting.Rules{"queue": "test", "postgres": "2.0"}}),
		Entry("one of several rules unmet", main, map[string]string{"queue": "gpu", "gpu": "*", "os": "windows"},
			&targeting.NoMatchingQueue{Rules: targeting.Rules{"queue": "gpu", "gpu": "*", "os": "windows"}}),
		Entry("a tag no queue has", main, map[string]string{"os": "windows"},
			&targeting.NoMatchingQueue{Rules: targeting.Rules{"os": "windows"}}),
		Entry("a queue key the cluster lacks", main, map[string]string{"queue": "mac"},
			&targeting.QueueNotInCluster{Queue: "mac", ClusterID: "main"}),
		Entry("no queue rule and no default queue", targeting.Cluster{ID: "bare", Queues: []config.Queue{gpu}}, nil,
			&targeting.NoMatchingQueue{Rules: targeting.Rules{}}),
		Entry("a * queue no queue meets", main, map[string]string{"queue": "*", "os": "windows"},
			&targeting.NoMatchingQueue{Rules: targeting.Rules{"queue": "*", "os": "windows"}}),
	)

	It("matches tag names and values case-sensitively", func() {
		_, err := targeting.Resolve(main, map[string]string{"queue": "gpu", "GPU": "a10"}, nil)
		Expect(err).To(MatchError(targeting.ErrUnplaced))
		_, err = targeting.Resolve(main, map[string]string{"queue": "gpu", "gpu": "A10"}, nil)
		Expect(err).To(MatchError(targeting.ErrUnplaced))
	})

	Describe("a step's rules over its pipeline's", func() {
		It("merges them key by key, the step's value winning", func() {
			Expect(targeting.Merge(map[string]string{"queue": "gpu"}, map[string]string{"queue": "default", "os": "linux"})).
				To(Equal(targeting.Rules{"queue": "gpu", "os": "linux"}))
			Expect(targeting.Resolve(main, map[string]string{"queue": "gpu"}, map[string]string{"queue": "test", "os": "linux"})).To(Equal(gpu))
		})

		It("keeps a pipeline rule the step doesn't name, which can leave no queue", func() {
			_, err := targeting.Resolve(main, map[string]string{"queue": "test"}, map[string]string{"os": "linux"})
			Expect(err).To(Equal(&targeting.NoMatchingQueue{Rules: targeting.Rules{"queue": "test", "os": "linux"}}))
		})

		It("uses the pipeline's rules for a step with none", func() {
			Expect(targeting.Resolve(main, nil, map[string]string{"queue": "test"})).To(Equal(postgres))
		})
	})
})

var _ = Describe("what a job on a queue sees and runs in", Label(testsupport.Unit, testsupport.Req(4), testsupport.Req(14)), func() {
	BeforeEach(testsupport.ForbidNetwork)

	It("sets a meta-data variable for each of the queue's tags, queue included, with shell-safe names", func() {
		q := queue("gpu", false, map[string]string{"gpu": "a10", "cuda-version": "12.4", "node.pool": "a"})
		Expect(targeting.MetaData(q)).To(Equal(map[string]string{
			"BUILDKITE_AGENT_META_DATA_QUEUE":        "gpu",
			"BUILDKITE_AGENT_META_DATA_GPU":          "a10",
			"BUILDKITE_AGENT_META_DATA_CUDA_VERSION": "12.4",
			"BUILDKITE_AGENT_META_DATA_NODE_POOL":    "a",
		}))
	})

	It("specifies the environment from the queue's template, with its tags but queue as the agent's", func() {
		deadline := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
		spec := targeting.EnvSpecFor(gpu, targeting.Job{ID: "j1", EnvID: "e1", Deadline: deadline})
		Expect(spec).To(Equal(exec.EnvSpec{
			ID: "e1", JobID: "j1", Queue: "gpu",
			Template: exec.Template{Image: "agent@sha256:abc", Resources: exec.Resources{MilliCPU: 2000, MemoryMiB: 4096, DiskMiB: 8192, Arch: "arm64"}},
			Env:      map[string]string{"BUILDKITE_AGENT_TAGS": "gpu=a10,os=linux"},
			Deadline: deadline,
		}))
	})

	It("gives no agent tags for a queue with none but its key", func() {
		spec := targeting.EnvSpecFor(queue("plain", false, nil), targeting.Job{ID: "j1", EnvID: "e1"})
		Expect(spec.Queue).To(Equal("plain"))
		Expect(spec.Env).NotTo(HaveKey("BUILDKITE_AGENT_TAGS"))
	})
})
