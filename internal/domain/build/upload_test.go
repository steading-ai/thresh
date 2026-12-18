package build_test

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/build/buildtest"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/pipeline/dag"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// uploadBuild is a running build whose step j uploads: first has passed,
// j and sibling, released with it, run, and last waits behind the second
// wait.
const uploadBuild = `steps:
  - {key: first, command: a}
  - wait
  - {key: j, command: upload}
  - {key: sibling, command: b}
  - wait
  - {key: last, command: c}
`

// uuidFor is the n-th upload's uuid.
func uuidFor(n int) string { return fmt.Sprintf("%08x-0000-4000-8000-%012x", n, n) }

// pipelineJSON is the JSON of the pipeline yaml, as the agent sends it.
func pipelineJSON(steps ...map[string]any) json.RawMessage {
	raw, err := json.Marshal(map[string]any{"steps": steps})
	Expect(err).NotTo(HaveOccurred())
	return raw
}

// keyed returns the ID of the node with key in t's graph.
func keyed(t build.UploadTarget, key string) dag.ID {
	GinkgoHelper()
	for _, n := range t.Graph.Nodes {
		if n.Key == key {
			return n.ID
		}
	}
	Fail("no step has key " + key)
	return dag.None
}

// keys returns the keys, or kinds for a step without one, of ids.
func keys(t build.UploadTarget, ids []dag.ID) []string {
	out := make([]string, len(ids))
	for i, id := range ids {
		n := t.Graph.Nodes[id]
		out[i] = n.Key
		if out[i] == "" {
			out[i] = string(n.Kind)
		}
	}
	return out
}

// deps returns the keys, or kinds, of the nodes key depends on.
func deps(t build.UploadTarget, key string) []string {
	GinkgoHelper()
	var ids []dag.ID
	for _, e := range t.Graph.Nodes[keyed(t, key)].Deps {
		ids = append(ids, e.To)
	}
	return keys(t, ids)
}

var _ = Describe("Pipeline uploads", Label(testsupport.Unit, testsupport.Req(8), testsupport.Op("pipeline.upload"), testsupport.Op("pipeline.upload_status")), func() {
	var (
		ctx     context.Context
		store   *buildtest.Uploads
		uploads *build.Uploads
		j       build.Uploader
	)

	BeforeEach(func() {
		ctx = context.Background()
		store = buildtest.NewUploads()
		t, err := buildtest.Target("b1", uploadBuild, map[string]state.JobState{
			"first": state.JobFinished, "j": state.JobRunning, "sibling": state.JobRunning,
		})
		Expect(err).NotTo(HaveOccurred())
		store.AddBuild(t)
		other, err := buildtest.Target("b2", "steps:\n  - {key: k, command: x}\n", map[string]state.JobState{"k": state.JobRunning})
		Expect(err).NotTo(HaveOccurred())
		store.AddBuild(other)
		uploads = &build.Uploads{Store: store}
		j = build.Uploader{JobID: "b1-j"}
	})

	// upload accepts and applies an upload from j, returning its status.
	upload := func(n int, replace bool, steps ...map[string]any) build.Upload {
		GinkgoHelper()
		up, err := uploads.Accept(ctx, j, "b1-j", build.UploadRequest{UUID: uuidFor(n), Pipeline: pipelineJSON(steps...), Replace: replace})
		Expect(err).NotTo(HaveOccurred())
		Expect(up.State).To(Equal(build.UploadPending))
		Expect(uploads.Apply(ctx, "b1-j", up.UUID)).To(Succeed())
		got, err := uploads.Status(ctx, j, "b1-j", up.UUID)
		Expect(err).NotTo(HaveOccurred())
		return got
	}
	cmd := func(key string) map[string]any { return map[string]any{"key": key, "command": "echo " + key} }

	It("takes three concurrent identical uploads as one change, inserting its jobs once", func() {
		body := build.UploadRequest{UUID: uuidFor(1), Pipeline: pipelineJSON(cmd("x"), cmd("y"))}
		var wg sync.WaitGroup
		got := make([]build.Upload, 3)
		errs := make([]error, 3)
		for i := range 3 {
			wg.Go(func() { got[i], errs[i] = uploads.Accept(ctx, j, "b1-j", body) })
		}
		wg.Wait()
		for i := range 3 {
			Expect(errs[i]).NotTo(HaveOccurred())
			Expect(got[i].UUID).To(Equal(uuidFor(1)))
			Expect(got[i].Digest).To(Equal(got[0].Digest))
		}
		Expect(store.Creates).To(Equal(1))
		for range 3 {
			wg.Go(func() { Expect(uploads.Apply(ctx, "b1-j", uuidFor(1))).To(Succeed()) })
		}
		wg.Wait()
		Expect(store.Applied).To(Equal(1))
		t := store.Target("b1")
		Expect(t.Jobs[keyed(t, "x")]).To(HaveLen(1))
		Expect(t.Jobs[keyed(t, "y")]).To(HaveLen(1))

		again, err := uploads.Accept(ctx, j, "b1-j", body)
		Expect(err).NotTo(HaveOccurred())
		Expect(again.State).To(Equal(build.UploadApplied), "a retry after the 202 was lost finds the applied change")
	})

	It("refuses the uuid of an accepted upload with another body", func() {
		_, err := uploads.Accept(ctx, j, "b1-j", build.UploadRequest{UUID: uuidFor(1), Pipeline: pipelineJSON(cmd("x"))})
		Expect(err).NotTo(HaveOccurred())
		_, err = uploads.Accept(ctx, j, "b1-j", build.UploadRequest{UUID: uuidFor(1), Pipeline: pipelineJSON(cmd("y"))})
		Expect(err).To(MatchError(build.ErrUploadReused))
		_, err = uploads.Accept(ctx, j, "b1-j", build.UploadRequest{UUID: uuidFor(1), Pipeline: pipelineJSON(cmd("x")), Replace: true})
		Expect(err).To(MatchError(build.ErrUploadReused), "replace is part of the body")
	})

	It("refuses a uuid that isn't a lower-case UUID, and a pipeline that isn't an object", func() {
		_, err := uploads.Accept(ctx, j, "b1-j", build.UploadRequest{UUID: strings.ToUpper(uuidFor(0xabc)), Pipeline: pipelineJSON(cmd("x"))})
		Expect(err).To(MatchError(build.ErrUploadInvalid))
		_, err = uploads.Accept(ctx, j, "b1-j", build.UploadRequest{UUID: uuidFor(1), Pipeline: json.RawMessage(`["x"]`)})
		Expect(err).To(MatchError(build.ErrUploadInvalid))
	})

	It("inserts the uploaded steps after the uploading step and before the next wait", func() {
		Expect(upload(1, false, cmd("x"), cmd("y")).State).To(Equal(build.UploadApplied))
		t := store.Target("b1")
		Expect(keys(t, t.Graph.TopLevel())).To(Equal([]string{"first", "wait", "j", "x", "y", "sibling", "wait", "last"}))
		Expect(deps(t, "x")).To(Equal([]string{"wait"}), "x follows the wait before j, as j does")
		Expect(deps(t, "sibling")).To(Equal([]string{"wait"}), "sibling keeps its dependencies")
		second := t.Graph.TopLevel()[6]
		var after []string
		for _, e := range t.Graph.Nodes[second].Deps {
			after = append(after, keys(t, []dag.ID{e.To})...)
		}
		Expect(after).To(ContainElements("j", "sibling", "x", "y"), "the next wait waits for the uploaded steps")
		x := t.Jobs[keyed(t, "x")][0]
		Expect(x.State).To(Equal(state.JobPending))
		Expect(x.UploadOrder).To(BeNumerically(">", t.Jobs[keyed(t, "last")][0].UploadOrder))
		Expect(store.Steps[x.StepID].Step.Command.Command).To(Equal("echo x"))
		Expect(t.GraphVersion).To(Equal(state.Version(2)))
	})

	It("chains an uploaded wait after the uploading step, and the next wait after the upload", func() {
		Expect(upload(1, false, cmd("x"), map[string]any{"wait": nil}, cmd("y")).State).To(Equal(build.UploadApplied))
		t := store.Target("b1")
		order := t.Graph.TopLevel()
		Expect(keys(t, order)).To(Equal([]string{"first", "wait", "j", "x", "wait", "y", "sibling", "wait", "last"}))
		uploaded := order[4]
		var waited []string
		for _, e := range t.Graph.Nodes[uploaded].Deps {
			waited = append(waited, keys(t, []dag.ID{e.To})...)
		}
		Expect(waited).To(ConsistOf("j", "x", "wait"), "the uploaded wait waits for j and x, and the wait before them")
		Expect(t.Graph.Nodes[keyed(t, "y")].Deps).To(ConsistOf(HaveField("To", uploaded)))
		var next []dag.ID
		for _, e := range t.Graph.Nodes[order[7]].Deps {
			next = append(next, e.To)
		}
		Expect(next).To(ContainElements(uploaded, keyed(t, "y")))
	})

	It("puts a later upload from the step after the steps of its earlier ones", func() {
		Expect(upload(1, false, cmd("x")).State).To(Equal(build.UploadApplied))
		Expect(upload(2, false, cmd("y")).State).To(Equal(build.UploadApplied))
		t := store.Target("b1")
		Expect(keys(t, t.Graph.TopLevel())).To(Equal([]string{"first", "wait", "j", "x", "y", "sibling", "wait", "last"}))
	})

	It("rejects a pipeline with a cycle, naming its keys, and creates no job", func() {
		got := upload(1, false,
			map[string]any{"key": "a", "command": "a", "depends_on": "b"},
			map[string]any{"key": "b", "command": "b", "depends_on": "a"})
		Expect(got.State).To(Equal(build.UploadRejected))
		Expect(got.Message).To(And(ContainSubstring(`"a"`), ContainSubstring(`"b"`), ContainSubstring("cycle")))
		Expect(store.Applied).To(BeZero())
		Expect(store.Target("b1").GraphVersion).To(Equal(state.Version(1)))
	})

	It("rejects an upload of 501 steps, naming the limit", func() {
		steps := make([]map[string]any, 501)
		for i := range steps {
			steps[i] = map[string]any{"command": fmt.Sprint("echo ", i)}
		}
		got := upload(1, false, steps...)
		Expect(got.State).To(Equal(build.UploadRejected))
		Expect(got.Message).To(ContainSubstring("limit of 500 per upload"))
		Expect(store.Applied).To(BeZero())
	})

	DescribeTable("rejects a step whose stored definition passes the bound, naming the step and the limit, and stages nothing",
		func(env map[string]string, steps ...map[string]any) {
			t := store.Target("b1")
			t.Env = env
			store.AddBuild(t)
			got := upload(1, false, steps...)
			Expect(got.State).To(Equal(build.UploadRejected))
			Expect(got.Message).To(And(HavePrefix("steps[1]: "), HaveSuffix(fmt.Sprintf("Thresh stores at most %d for a step", build.MaxStepBytes))))
			Expect(store.Applied).To(BeZero())
			Expect(store.Staging).To(BeEmpty())
			Expect(store.Target("b1").GraphVersion).To(Equal(state.Version(1)))
		},
		Entry("by its command", nil, cmd("small"), map[string]any{"command": strings.Repeat("x", build.MaxStepBytes)}),
		Entry("by the build's environment it inherits, measured after inheritance", map[string]string{"BIG": strings.Repeat("x", build.MaxEnvBytes-3)},
			cmd("small"), map[string]any{"command": "y", "env": map[string]any{"OWN": strings.Repeat("y", build.MaxStepBytes-build.MaxEnvBytes/2)}}),
	)

	It("names the same jobs when it applies again after another write moved the build", func() {
		var first []string
		store.BeforeCommit = func(t *build.UploadTarget) {
			for id := range store.Staging {
				first = append(first, id)
			}
			// Another upload inserted a step with a job ahead of this one.
			w := dag.ID(len(t.Graph.Nodes))
			t.Graph.Nodes = append(t.Graph.Nodes, dag.Node{ID: w, Key: "w", Kind: dag.Command})
			t.Jobs[w] = []build.Job{{ID: "b1-w", BuildID: "b1", State: state.JobPending, Version: 1, Attempt: 1, UploadOrder: 100}}
			t.GraphVersion++
		}
		got := upload(1, false, map[string]any{"key": "x", "command": "x"}, map[string]any{"key": "y", "command": "y"})
		Expect(got.State).To(Equal(build.UploadApplied))
		Expect(first).To(HaveLen(2))
		t := store.Target("b1")
		Expect(append(buildtest.JobsOf(t, keyed(t, "x")), buildtest.JobsOf(t, keyed(t, "y"))...)).To(ConsistOf(first))
		Expect(store.Staging).To(BeEmpty())
	})

	It("removes the jobs an apply wrote when a later apply rejects the upload", func() {
		store.BeforeCommit = func(t *build.UploadTarget) {
			// Another upload took the key x first.
			t.Graph.Nodes = append(t.Graph.Nodes, dag.Node{ID: dag.ID(len(t.Graph.Nodes)), Key: "x", Kind: dag.Command})
			t.GraphVersion++
		}
		got := upload(1, false, map[string]any{"key": "x", "command": "x"})
		Expect(got.State).To(Equal(build.UploadRejected))
		Expect(got.Message).To(ContainSubstring(`"x"`))
		Expect(store.Staging).To(BeEmpty())
		Expect(store.Steps).To(BeEmpty())
	})

	It("fails an upload the build moved under on every attempt, removing what the attempts wrote", func() {
		uploads.Attempts = 3
		var bump func(*build.UploadTarget)
		bump = func(t *build.UploadTarget) {
			t.GraphVersion++
			store.BeforeCommit = bump
		}
		store.BeforeCommit = bump
		got := upload(1, false, map[string]any{"key": "x", "command": "x"})
		Expect(got.State).To(Equal(build.UploadFailed))
		Expect(got.Message).To(ContainSubstring("3 attempts"))
		Expect(store.Staging).To(BeEmpty())
	})

	It("gives each step of an uploaded group the build's env under its own", func() {
		t := store.Target("b1")
		t.Env = map[string]string{"FROM_BUILD": "1", "SHARED": "build"}
		store.AddBuild(t)
		got := upload(1, false, map[string]any{"group": "G", "key": "g", "steps": []map[string]any{
			{"key": "x", "command": "x", "env": map[string]any{"SHARED": "step"}},
		}})
		Expect(got.State).To(Equal(build.UploadApplied), got.Message)
		var env map[string]string
		for _, st := range store.Steps {
			if st.Step.Key == "x" {
				env = st.Step.Env
			}
		}
		Expect(env).To(Equal(map[string]string{"FROM_BUILD": "1", "SHARED": "step"}))
	})

	It("cuts a long rejection's message to MaxUploadMessage bytes", func() {
		steps := make([]map[string]any, 300)
		for i := range steps {
			steps[i] = map[string]any{"command": "x", "depends_on": fmt.Sprintf("no-such-step-%03d", i)}
		}
		got := upload(1, false, steps...)
		Expect(got.State).To(Equal(build.UploadRejected))
		Expect(len(got.Message)).To(BeNumerically("<=", build.MaxUploadMessage))
		Expect(got.Message).To(And(ContainSubstring("no-such-step-000"), HaveSuffix("…")))
	})

	It("rejects a key a step of the build already has", func() {
		got := upload(1, false, cmd("first"))
		Expect(got.State).To(Equal(build.UploadRejected))
		Expect(got.Message).To(ContainSubstring(`"first"`))
	})

	It("takes a trigger step, whose target it resolves only when the step runs", func() {
		Expect(upload(1, false, map[string]any{"key": "t", "trigger": "no-such-pipeline"}).State).To(Equal(build.UploadApplied))
		t := store.Target("b1")
		Expect(t.Jobs[keyed(t, "t")]).To(HaveLen(1))
	})

	It("lets an uploaded step depend on a step of the build by key", func() {
		Expect(upload(1, false, map[string]any{"key": "x", "command": "x", "depends_on": "first"}).State).To(Equal(build.UploadApplied))
		t := store.Target("b1")
		Expect(deps(t, "x")).To(Equal([]string{"first"}))
	})

	It("keeps the steps an if or a branches filter excludes out of the build", func() {
		Expect(upload(1, false,
			map[string]any{"key": "on-main", "command": "a", "if": `build.branch == "main"`},
			map[string]any{"key": "elsewhere", "command": "b", "if": `build.branch == "other"`},
			map[string]any{"key": "release", "command": "c", "branches": "release/*"},
		).State).To(Equal(build.UploadApplied))
		t := store.Target("b1")
		Expect(keys(t, t.Graph.TopLevel())).To(Equal([]string{"first", "wait", "j", "on-main", "sibling", "wait", "last"}))
	})

	It("expands a matrix step into a job per combination, each with its own step", func() {
		Expect(upload(1, false, map[string]any{"key": "m", "command": "echo {{matrix}}", "matrix": []string{"a", "b"}}).State).To(Equal(build.UploadApplied))
		t := store.Target("b1")
		jobs := t.Jobs[keyed(t, "m")]
		Expect(jobs).To(HaveLen(2))
		var commands []string
		for _, bj := range jobs {
			commands = append(commands, store.Steps[bj.StepID].Step.Command.Command)
		}
		Expect(commands).To(ConsistOf("echo a", "echo b"))
	})

	It("with replace, removes the steps that haven't started, whose jobs the next evaluation cancels", func() {
		Expect(upload(1, true, cmd("z")).State).To(Equal(build.UploadApplied))
		t := store.Target("b1")
		Expect(keys(t, t.Graph.TopLevel())).To(Equal([]string{"first", "wait", "j", "z", "sibling"}), "sibling is running, so it stays")
		Expect(t.Graph.Nodes[keyed(t, "last")].Removed).To(BeTrue())
		p, err := build.Decide(t.Snapshot)
		Expect(err).NotTo(HaveOccurred())
		Expect(p.Jobs).To(ContainElements(
			And(HaveField("ID", "b1-last"), HaveField("To", state.JobCanceled)),
			And(HaveField("ID", t.Jobs[keyed(t, "z")][0].ID), HaveField("To", state.JobRunnable)),
		))
	})

	It("refuses another job's credential, and an upload from a job that has ended", func() {
		_, err := uploads.Accept(ctx, build.Uploader{JobID: "b2-k"}, "b1-j", build.UploadRequest{UUID: uuidFor(1), Pipeline: pipelineJSON(cmd("x"))})
		Expect(err).To(MatchError(build.ErrNotYours))
		_, err = uploads.Accept(ctx, build.Uploader{EnvID: "env-b2-k"}, "b1-j", build.UploadRequest{UUID: uuidFor(1), Pipeline: pipelineJSON(cmd("x"))})
		Expect(err).To(MatchError(build.ErrNotYours))
		_, err = uploads.Accept(ctx, build.Uploader{EnvID: "env-b1-j"}, "b1-j", build.UploadRequest{UUID: uuidFor(1), Pipeline: pipelineJSON(cmd("x"))})
		Expect(err).NotTo(HaveOccurred(), "the agent token of the environment holding the job may upload")

		store.SetJobState("b1", "b1-j", state.JobFinished)
		_, err = uploads.Accept(ctx, j, "b1-j", build.UploadRequest{UUID: uuidFor(2), Pipeline: pipelineJSON(cmd("y"))})
		Expect(err).To(MatchError(build.ErrNotYours))
	})

	It("answers a status request for another job's upload as one for no upload (R25)", Label(testsupport.Req(25)), func() {
		_, err := uploads.Accept(ctx, build.Uploader{JobID: "b2-k"}, "b2-k", build.UploadRequest{UUID: uuidFor(1), Pipeline: pipelineJSON(cmd("x"))})
		Expect(err).NotTo(HaveOccurred())
		_, err = uploads.Status(ctx, j, "b1-j", uuidFor(1))
		Expect(err).To(MatchError(build.ErrNotFound), "j has no upload under the other job's uuid")
		_, err = uploads.Status(ctx, j, "b2-k", uuidFor(1))
		Expect(err).To(MatchError(build.ErrNotFound), "j's token doesn't reach the other job's uploads")
	})

	It("rejects an upload to a build that has ended", func() {
		up, err := uploads.Accept(ctx, j, "b1-j", build.UploadRequest{UUID: uuidFor(1), Pipeline: pipelineJSON(cmd("x"))})
		Expect(err).NotTo(HaveOccurred())
		t := store.Target("b1")
		t.State = state.BuildCanceled
		store.AddBuild(t)
		Expect(uploads.Apply(ctx, "b1-j", up.UUID)).To(Succeed())
		got, err := uploads.Status(ctx, j, "b1-j", up.UUID)
		Expect(err).NotTo(HaveOccurred())
		Expect(got.State).To(Equal(build.UploadRejected))
		Expect(got.Message).To(ContainSubstring("canceled"))
	})
})
