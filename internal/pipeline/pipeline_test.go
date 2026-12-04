package pipeline_test

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/pipeline"
	"github.com/steading-ai/thresh/internal/testsupport"
)

func parse(src string) *pipeline.Pipeline {
	GinkgoHelper()
	p, err := pipeline.Parse(strings.NewReader(src))
	Expect(err).NotTo(HaveOccurred())
	return p
}

func parseErrors(src string) pipeline.Errors {
	GinkgoHelper()
	_, err := pipeline.Parse(strings.NewReader(src))
	var errs pipeline.Errors
	Expect(err).To(BeAssignableToTypeOf(errs))
	return err.(pipeline.Errors)
}

func validate(src string, b pipeline.Build) pipeline.Errors {
	GinkgoHelper()
	err := pipeline.Validate(parse(src), b)
	if err == nil {
		return nil
	}
	return err.(pipeline.Errors)
}

func paths(errs pipeline.Errors) []string {
	out := make([]string, len(errs))
	for i, e := range errs {
		out[i] = e.Path
	}
	return out
}

// Parsing and validation are the invariants the native API and
// pipeline.upload share (R30); specs of priority and concurrency also
// carry R15.
var labels = Label(testsupport.Unit, testsupport.Req(30), testsupport.Op("pipeline.upload"))

var _ = Describe("Parse", labels, func() {
	BeforeEach(func() { testsupport.ForbidNetwork() })

	It("reads string steps: wait and block as their kinds, anything else as a command", func() {
		p := parse(`steps: ["echo a", "wait", "echo b", "block", "input"]`)
		var kinds []pipeline.Kind
		for _, st := range p.Steps {
			kinds = append(kinds, st.Kind)
		}
		Expect(kinds).To(Equal([]pipeline.Kind{pipeline.KindCommand, pipeline.KindWait, pipeline.KindCommand, pipeline.KindBlock, pipeline.KindInput}))
		Expect(p.Steps[0].Command.Command).To(Equal("echo a"))
		Expect(p.Steps[2].Command.Command).To(Equal("echo b"))
	})

	It("reads a top-level list as the steps, and JSON as YAML", func() {
		p := parse(`[{"command": "make", "key": "build", "priority": 3}]`)
		Expect(p.Steps).To(HaveLen(1))
		Expect(p.Steps[0].Key).To(Equal("build"))
		Expect(p.Steps[0].Priority).To(Equal(3))
	})

	It("takes the aliases of keys, labels, commands and step types", func() {
		p := parse(`
steps:
  - id: a
    name: First
    commands: [one, two]
  - identifier: b
    type: script
    command: three
  - waiter: ~
  - manual: Approve
  - type: input
    prompt: Who?
`)
		Expect(p.Steps[0].Key).To(Equal("a"))
		Expect(p.Steps[0].Label).To(Equal("First"))
		Expect(p.Steps[0].Command.Command).To(Equal("one\ntwo"))
		Expect(p.Steps[1].Key).To(Equal("b"))
		Expect(p.Steps[1].Kind).To(Equal(pipeline.KindCommand))
		Expect(p.Steps[2].Kind).To(Equal(pipeline.KindWait))
		Expect(p.Steps[3].Kind).To(Equal(pipeline.KindBlock))
		Expect(p.Steps[3].Label).To(Equal("Approve"))
		Expect(p.Steps[4].Kind).To(Equal(pipeline.KindInput))
		Expect(p.Steps[4].Input.Prompt).To(Equal("Who?"))
	})

	It("merges the concurrency map over the top-level attributes, a null clearing one", Label(testsupport.Req(15)), func() {
		p := parse(`
steps:
  - command: a
    concurrency: {limit: 2, group: g, method: null, cancel_in_progress: true}
    concurrency_method: eager
  - command: b
    concurrency: 1
    concurrency_group: h
    concurrency_method: eager
`)
		two, one := 2, 1
		Expect(p.Steps[0].Concurrency).To(Equal(&pipeline.Concurrency{Limit: &two, Group: "g", CancelInProgress: true}))
		Expect(p.Steps[1].Concurrency).To(Equal(&pipeline.Concurrency{Limit: &one, Group: "h", Method: "eager"}))
		Expect(parse(`steps: [{command: a, concurrency: null}]`).Steps[0].Concurrency).To(BeNil())
	})

	It("folds the singular plugin into plugins", func() {
		p := parse(`steps: [{command: a, plugin: {docker#v5.0.0: {image: alpine}}}]`)
		Expect(p.Steps[0].Plugins).To(Equal([]any{map[string]any{"github.com/buildkite-plugins/docker-buildkite-plugin#v5.0.0": map[string]any{"image": "alpine"}}}))
		Expect(p.Steps[0].Raw).To(BeNil())
	})

	It("says why a step of a known kind couldn't be read", func() {
		errs := parseErrors(`steps: [{command: a, env: 5}, {type: command, matrix: 5}]`)
		Expect(paths(errs)).To(Equal([]string{"steps[0]", "steps[1]"}))
		for _, e := range errs {
			Expect(e.Message).To(HavePrefix("can't be read as a command step: "))
		}
	})

	DescribeTable("refuses a document that isn't one pipeline",
		func(src, want string) {
			Expect(parseErrors(src).Error()).To(Equal(want))
		},
		Entry("empty", "", "the pipeline is empty"),
		Entry("only a comment", "# nothing\n", "the pipeline is empty"),
		Entry("two documents", "steps: [{command: a}]\n---\nsteps: [{command: b}]\n", "the upload holds 2 YAML documents; a pipeline is one"),
		Entry("a mapping without steps", "command: a\n", "steps: is missing; a pipeline needs steps"),
	)

	It("normalises depends_on, agents, branches, skip and soft_fail", func() {
		p := parse(`
steps:
  - command: a
    depends_on:
      - x
      - step: y
        allow_failure: true
    agents: ["queue=deploy", "os=linux"]
    branches: "main release/*"
    skip: flaky
    soft_fail: [{exit_status: 1}, {exit_status: "*"}]
`)
		st := p.Steps[0]
		Expect(st.DependsOn).To(Equal([]pipeline.Dependency{{Key: "x"}, {Key: "y", AllowFailure: true}}))
		Expect(st.Agents).To(Equal(map[string]string{"queue": "deploy", "os": "linux"}))
		Expect(st.Branches).To(Equal([]string{"main", "release/*"}))
		Expect(st.Skip).To(Equal(&pipeline.Skip{Reason: "flaky"}))
		Expect(st.SoftFail).To(Equal(&pipeline.SoftFail{ExitStatuses: []pipeline.ExitStatus{{Codes: []int{1}}, {Any: true}}}))
	})

	It("reads agent_query_rules as agents, and the top-level agents as the steps' default", func() {
		p := parse(`
agents: {queue: build, docker: ~}
steps:
  - command: a
    agent_query_rules: ["os=linux"]
  - command: b
`)
		Expect(p.Steps[0].Agents).To(Equal(map[string]string{"os": "linux"}))
		Expect(p.Steps[1].Agents).To(BeNil())
		Expect(p.Agents()).To(Equal(map[string]string{"queue": "build", "docker": ""}))
		Expect(parse("steps: [{command: a}]").Agents()).To(BeNil())
		Expect(parse("steps: [{command: a, agents: {os: linux}, agent_query_rules: ~}]").Steps[0].Agents).To(Equal(map[string]string{"os": "linux"}))
		Expect(parse("steps: [{command: a, agents: ~, agent_query_rules: [os=linux]}]").Steps[0].Agents).To(Equal(map[string]string{"os": "linux"}))
	})

	It("refuses a step that sets agents and agent_query_rules, and a top-level agents of the wrong shape", func() {
		errs := parseErrors(`
agents: linux
steps:
  - command: a
    agents: {os: linux}
    agent_query_rules: {os: mac}
`)
		Expect(errs).To(ContainElement(HaveField("Path", "agents")))
		Expect(errs).To(ContainElement(HaveField("Path", "steps[0].agent_query_rules")))
	})

	It("keeps the attributes it doesn't model, and the signature, for the agent", func() {
		p := parse(`
steps:
  - command: a
    plugins:
      - docker#v5.0.0: {image: alpine}
    if_changed: "src/**"
    signature: {algorithm: EdDSA, signed_fields: [command], value: sig}
notify:
  - email: a@example.com
`)
		st := p.Steps[0]
		Expect(st.Raw).To(Equal(map[string]any{"if_changed": "src/**"}))
		Expect(st.Plugins).To(Equal([]any{map[string]any{"github.com/buildkite-plugins/docker-buildkite-plugin#v5.0.0": map[string]any{"image": "alpine"}}}))
		Expect(st.Command.Signature).To(Equal(&pipeline.Signature{Algorithm: "EdDSA", SignedFields: []string{"command"}, Value: "sig"}))
		Expect(p.Raw).To(HaveKey("notify"))
	})

	It("reports each attribute of the wrong shape at its path", func() {
		errs := parseErrors(`
steps:
  - command: a
    priority: high
    depends_on: [{allow_failure: true}]
  - group: g
    steps:
      - group: inner
        steps: [{command: b}]
  - frobnicate: true
  - type: rocket
`)
		Expect(paths(errs)).To(Equal([]string{
			"steps[0].depends_on[0].step",
			"steps[0].priority",
			"steps[1].steps[0]",
			"steps[2]",
			"steps[3].type",
		}))
	})

	It("refuses a document that isn't YAML", func() {
		_, err := pipeline.Parse(strings.NewReader("steps: [unclosed"))
		Expect(err).To(HaveOccurred())
	})
})

var _ = Describe("Validate", labels, func() {
	BeforeEach(func() { testsupport.ForbidNetwork() })

	It("refuses an upload of 501 jobs, naming the limit of 500", func() {
		src := "steps:\n" + strings.Repeat("  - command: x\n", 501)
		errs := validate(src, pipeline.Build{})
		Expect(errs).To(HaveLen(1))
		Expect(errs[0].Error()).To(Equal("steps: make 501 jobs, over Buildkite's limit of 500 per upload"))
		Expect(validate("steps:\n"+strings.Repeat("  - command: x\n", 500), pipeline.Build{})).To(BeEmpty())
	})

	It("refuses an upload that would take the build over 4,000 jobs", func() {
		src := "steps:\n" + strings.Repeat("  - command: x\n", 10)
		errs := validate(src, pipeline.Build{Jobs: 3991})
		Expect(errs).To(HaveLen(1))
		Expect(errs[0].Error()).To(Equal("steps: would give the build 4001 jobs, over Buildkite's limit of 4000 per build"))
		Expect(validate(src, pipeline.Build{Jobs: 3990})).To(BeEmpty())
	})

	It("counts parallelism and matrix combinations, with adjustments, as jobs", func() {
		p := parse(`
steps:
  - command: a
    parallelism: 3
  - command: b
    matrix:
      setup: {os: [linux, mac], arch: [amd64, arm64]}
      adjustments:
        - with: {os: mac, arch: amd64}
          skip: true
        - with: {os: windows, arch: amd64}
  - group: g
    steps: [{command: c, matrix: [x, y]}]
`)
		Expect(pipeline.Jobs(p)).To(Equal(3 + 4 + 2))
	})

	It("counts a repeated or impossible adjustment once, and never below zero", func() {
		p := parse(`
steps:
  - command: a
    matrix:
      setup: {a: [x, x, y]}
      adjustments:
        - {with: {a: x}, skip: true}
        - {with: {a: x}, skip: true}
        - {with: {a: z}}
        - {with: {a: z}}
  - command: b
    matrix:
      setup: {a: [x]}
      adjustments: [{with: {a: x}, skip: true}]
`)
		Expect(pipeline.Jobs(p)).To(Equal(2 + 0))
	})

	It("can't be taken under the limits by an overflowing or offsetting count", func() {
		overflow := validate(`steps: [{command: a, parallelism: 4611686018427387904, matrix: {setup: {a: [1, 2, 3, 4]}}}]`, pipeline.Build{})
		Expect(paths(overflow)).To(Equal([]string{"steps[0].parallelism", "steps", "steps"}))
		offset := validate("steps:\n"+strings.Repeat("  - command: x\n", 501)+`  - command: a
    matrix:
      setup: {a: [1]}
      adjustments: [{with: {a: 1}, skip: true}, {with: {a: 1}, skip: true}]
`, pipeline.Build{})
		Expect(offset.Error()).To(Equal("steps: make 501 jobs, over Buildkite's limit of 500 per upload"))
	})

	It("refuses a matrix of more than 50 jobs", func() {
		values := make([]string, 17)
		for i := range values {
			values[i] = fmt.Sprint(i)
		}
		errs := validate("steps: [{command: a, matrix: {setup: {a: [x, y, z], b: ["+strings.Join(values, ",")+"]}}}]", pipeline.Build{})
		Expect(errs).To(HaveLen(1))
		Expect(errs[0].Error()).To(Equal("steps[0].matrix: makes 51 jobs, over Buildkite's limit of 50 per step"))
	})

	It("reports a duplicate key, an unknown depends_on and a cycle, each at its path", func() {
		errs := validate(`
steps:
  - {key: a, command: x, depends_on: b}
  - {key: b, command: x, depends_on: a}
  - {key: a, command: x}
  - {key: c, command: x, depends_on: [nowhere]}
`, pipeline.Build{})
		Expect(errs.Error()).To(Equal(strings.Join([]string{
			`steps[2].key: "a" is already the key of steps[0]`,
			`steps[3].depends_on[0]: names "nowhere", which no step in the build has as its key`,
			`steps[1].depends_on[0]: makes a dependency cycle: "a" → "b" → "a"`,
		}, "\n")))
	})

	It("accepts depends_on targets and refuses keys that the build already has", func() {
		errs := validate(`steps: [{key: deploy, command: x, depends_on: test}]`, pipeline.Build{Keys: map[string]bool{"test": true, "deploy": true}})
		Expect(paths(errs)).To(Equal([]string{"steps[0].key"}))
	})

	It("refuses the a and b cycle, naming both keys", func() {
		errs := validate(`steps: [{key: a, command: x, depends_on: b}, {key: b, command: x, depends_on: a}]`, pipeline.Build{})
		Expect(errs.Error()).To(Equal(`steps[1].depends_on[0]: makes a dependency cycle: "a" → "b" → "a"`))
	})

	It("finds cycles through a group's keyless steps, and through a group's own depends_on", func() {
		errs := validate(`
steps:
  - {group: g, key: g, steps: [{command: x, depends_on: g}]}
  - {group: h, key: h, steps: [{command: x, depends_on: other}]}
  - {key: other, command: y, depends_on: h}
  - {group: i, key: i, depends_on: inner, steps: [{command: x, key: inner}]}
`, pipeline.Build{})
		Expect(errs.Error()).To(Equal(strings.Join([]string{
			`steps[0].steps[0].depends_on[0]: makes a dependency cycle: "g" → the keyless step at steps[0].steps[0] → "g"`,
			`steps[2].depends_on[0]: makes a dependency cycle: "h" → the keyless step at steps[1].steps[0] → "other" → "h"`,
			`steps[3].depends_on[0]: makes a dependency cycle: "inner" → "inner"`,
		}, "\n")))
	})

	It("finds a step depending on its own group, and on itself", func() {
		errs := validate(`
steps:
  - group: g
    key: g
    steps: [{key: inner, command: x, depends_on: g}]
  - {key: self, command: x, depends_on: self}
`, pipeline.Build{})
		Expect(errs.Error()).To(Equal(strings.Join([]string{
			`steps[0].steps[0].depends_on[0]: makes a dependency cycle: "g" → "inner" → "g"`,
			`steps[1].depends_on[0]: makes a dependency cycle: "self" → "self"`,
		}, "\n")))
	})

	It("refuses a UUID key and the documented attribute ranges", Label(testsupport.Req(15)), func() {
		errs := validate(`
steps:
  - key: 00000000-0000-0000-0000-000000000000
    command: x
    priority: 2147483648
    concurrency: 2
    concurrency_method: random
    retry: {automatic: {limit: 11, exit_status: 256}}
`, pipeline.Build{})
		Expect(paths(errs)).To(Equal([]string{
			"steps[0].key",
			"steps[0].priority",
			"steps[0].concurrency",
			"steps[0].concurrency_method",
			"steps[0].retry.automatic[0].limit",
			"steps[0].retry.automatic[0].exit_status",
		}))
		Expect(paths(parseErrors(`steps: [{block: b, blocked_state: stuck}]`))).To(Equal([]string{"steps[0].blocked_state"}))
		Expect(paths(parseErrors(`steps: [{command: a, skip: "` + strings.Repeat("é", 71) + `"}]`))).To(Equal([]string{"steps[0].skip"}))
		Expect(paths(validate(`steps: [{command: a, concurrency: 1, concurrency_group: "`+strings.Repeat("é", 200)+`"}]`, pipeline.Build{}))).To(BeEmpty())
		Expect(paths(validate(`steps: [{command: a, matrix: {setup: []}}]`, pipeline.Build{}))).To(Equal([]string{"steps[0].matrix.setup"}))
	})

	It("refuses a positive concurrency limit without a group in Buildkite's words, in either syntax", Label(testsupport.Req(15)), func() {
		for _, src := range []string{`steps: [{command: a, concurrency: 2}]`, `steps: [{command: a, concurrency: {limit: 2}}]`} {
			errs := validate(src, pipeline.Build{})
			Expect(paths(errs)).To(Equal([]string{"steps[0].concurrency"}))
			Expect(errs.Error()).To(ContainSubstring("concurrency_group_id"))
			Expect(errs.Error()).To(ContainSubstring("A positive concurrency limit requires a group name"))
		}
		Expect(validate(`steps: [{command: a, concurrency: 0}]`, pipeline.Build{})).To(BeEmpty())
		Expect(validate(`steps: [{command: a, concurrency: {limit: 1, group: g, cancel_in_progress: true}}]`, pipeline.Build{})).To(BeEmpty())
	})
})

var _ = Describe("the fixtures from Buildkite's documentation", labels, func() {
	BeforeEach(func() { testsupport.ForbidNetwork() })

	It("each parse into their golden model", func() {
		fixtures, err := filepath.Glob("testdata/*.yaml")
		Expect(err).NotTo(HaveOccurred())
		Expect(fixtures).NotTo(BeEmpty())
		for _, fixture := range fixtures {
			src, err := os.ReadFile(fixture)
			Expect(err).NotTo(HaveOccurred())
			got, err := pipeline.Golden(src)
			Expect(err).NotTo(HaveOccurred(), fixture)
			want, err := os.ReadFile(strings.TrimSuffix(fixture, ".yaml") + ".golden.json")
			Expect(err).NotTo(HaveOccurred(), fixture)
			Expect(string(got)).To(Equal(string(want)), fixture)
		}
	})
})

var _ = Describe("Graph", labels, func() {
	It("builds the dependency graph of every fixture that validates on its own", func() {
		fixtures, err := filepath.Glob("testdata/*.yaml")
		Expect(err).NotTo(HaveOccurred())
		built := 0
		for _, fixture := range fixtures {
			src, err := os.ReadFile(fixture)
			Expect(err).NotTo(HaveOccurred())
			p, err := pipeline.Parse(bytes.NewReader(src))
			Expect(err).NotTo(HaveOccurred(), fixture)
			if pipeline.Validate(p, pipeline.Build{}) != nil {
				// An excerpt whose depends_on names a step the page doesn't
				// show.
				continue
			}
			_, err = pipeline.Graph(p, func(*pipeline.Step) bool { return true })
			Expect(err).NotTo(HaveOccurred(), fixture)
			built++
		}
		Expect(built).To(BeNumerically(">", len(fixtures)/2))
	})

	It("refuses block fields Buildkite documents no meaning for, each with its path", func() {
		errs := validate(`
steps:
  - block: b
    fields:
      - {text: t, key: "bad key"}
      - {select: s, key: s}
      - {text: t, select: s, key: both}
      - {key: neither}
      - {text: t, key: f, format: "("}
      - select: s
        key: d
        default: [x]
        options: [{label: X, value: x}, {value: y}]
`, pipeline.Build{})
		Expect(paths(errs)).To(Equal([]string{
			"steps[0].fields[0].key",
			"steps[0].fields[1].options",
			"steps[0].fields[2]",
			"steps[0].fields[3]",
			"steps[0].fields[4].format",
			"steps[0].fields[5].options[1]",
			"steps[0].fields[5].default",
		}))
	})
})
