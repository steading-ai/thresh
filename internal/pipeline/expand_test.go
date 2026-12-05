package pipeline_test

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/pipeline"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// expand parses a one-step pipeline and expands its step.
func expand(src string) []pipeline.JobSpec {
	GinkgoHelper()
	jobs, err := pipeline.Expand(parse(src).Steps[0])
	Expect(err).NotTo(HaveOccurred())
	return jobs
}

func expandErrors(src string) pipeline.Errors {
	GinkgoHelper()
	_, err := pipeline.Expand(parse(src).Steps[0])
	var errs pipeline.Errors
	Expect(err).To(BeAssignableToTypeOf(errs))
	return err.(pipeline.Errors)
}

func commands(jobs []pipeline.JobSpec) []string {
	out := make([]string, len(jobs))
	for i, j := range jobs {
		out[i] = j.Step.Command.Command
	}
	return out
}

var _ = Describe("Expand", labels, func() {
	BeforeEach(func() { testsupport.ForbidNetwork() })

	It("makes a job for each combination of a 3×4 matrix, less a skipped one, plus an added one", func() {
		jobs := expand(`
steps:
  - label: "{{matrix.os}} on {{matrix.arch}}"
    command: "build {{ matrix.os }} {{matrix.arch}}"
    matrix:
      setup:
        os: [linux, mac, windows]
        arch: [amd64, arm64, riscv, s390x]
      adjustments:
        - with: {os: mac, arch: s390x}
          skip: true
        - with: {os: plan9, arch: amd64}
`)
		Expect(jobs).To(HaveLen(12))
		Expect(commands(jobs)).To(Equal([]string{
			"build linux amd64", "build mac amd64", "build windows amd64",
			"build linux arm64", "build mac arm64", "build windows arm64",
			"build linux riscv", "build mac riscv", "build windows riscv",
			"build linux s390x", "build windows s390x",
			"build plan9 amd64",
		}))
		Expect(jobs[11].Matrix).To(Equal(pipeline.Combination{"os": "plan9", "arch": "amd64"}))
		Expect(jobs[0].Step.Label).To(Equal("linux on amd64"))
	})

	It("skips a combination an adjustment skips", func() {
		jobs := expand(`
steps:
  - command: "test {{matrix.os}} {{matrix.arch}}"
    matrix:
      setup: {os: [linux, macos], arch: [amd64, arm64]}
      adjustments: [{with: {os: macos, arch: amd64}, skip: true}]
`)
		Expect(commands(jobs)).To(ConsistOf("test linux amd64", "test linux arm64", "test macos arm64"))
	})

	It("substitutes into the label, command, env values, agents and plugins, and nowhere else", func() {
		jobs := expand(`
steps:
  - key: "build-{{matrix.os}}"
    label: "{{matrix.os}}"
    command: "make {{matrix.os}}"
    env: {"OS_{{matrix.os}}": "{{matrix.os}}"}
    agents: {"queue-{{matrix.os}}": "builder-{{matrix.os}}"}
    plugins:
      - docker#v5.13.0: {image: "golang:{{matrix.os}}"}
    artifact_paths: ["out/{{matrix.os}}/**"]
    concurrency: 1
    concurrency_group: "deploy-{{matrix.os}}"
    matrix:
      setup: {os: [linux]}
`)
		st := jobs[0].Step
		Expect(st.Label).To(Equal("linux"))
		Expect(st.Command.Command).To(Equal("make linux"))
		Expect(st.Env).To(Equal(map[string]string{"OS_{{matrix.os}}": "linux"}))
		Expect(st.Agents).To(Equal(map[string]string{"queue-linux": "builder-linux"}))
		Expect(fmt.Sprint(st.Plugins)).To(ContainSubstring("golang:linux"))
		Expect(st.ArtifactPaths).To(Equal([]string{"out/{{matrix.os}}/**"}))
		Expect(st.Key).To(Equal("build-{{matrix.os}}"))
		Expect(st.Concurrency.Group).To(Equal("deploy-{{matrix.os}}"))
	})

	It("leaves the step it expands unchanged", func() {
		p := parse(`steps: [{label: "{{matrix}}", command: "x {{matrix}}", env: {A: "{{matrix}}"}, matrix: [a, b]}]`)
		_, err := pipeline.Expand(p.Steps[0])
		Expect(err).NotTo(HaveOccurred())
		Expect(p.Steps[0].Label).To(Equal("{{matrix}}"))
		Expect(p.Steps[0].Command.Command).To(Equal("x {{matrix}}"))
		Expect(p.Steps[0].Env).To(Equal(map[string]string{"A": "{{matrix}}"}))
	})

	It("gives a combination its adjustment's soft_fail, true or false", func() {
		jobs := expand(`
steps:
  - command: "t {{matrix.os}}"
    soft_fail: true
    matrix:
      setup: {os: [linux, mac, windows]}
      adjustments:
        - {with: {os: mac}, soft_fail: false}
        - {with: {os: windows}, soft_fail: [{exit_status: 3}]}
`)
		Expect(jobs[0].Step.SoftFail).To(Equal(&pipeline.SoftFail{All: true}))
		Expect(jobs[1].Step.SoftFail).To(BeNil())
		Expect(jobs[2].Step.SoftFail.ExitStatuses).To(HaveLen(1))
	})

	It("makes parallelism jobs with their index and count in env", func() {
		jobs := expand(`steps: [{command: test, parallelism: 3, env: {A: b}}]`)
		Expect(jobs).To(HaveLen(3))
		for i, j := range jobs {
			Expect(j.Parallel).To(Equal(&pipeline.Parallel{Job: i, Count: 3}))
			Expect(j.Step.Env).To(Equal(map[string]string{
				"A":                          "b",
				pipeline.EnvParallelJob:      fmt.Sprint(i),
				pipeline.EnvParallelJobCount: "3",
			}))
		}
	})

	It("makes one job of any other step and none of a group", func() {
		p := parse(`steps: [{command: a}, wait, {block: b}, {trigger: t}, {group: g, steps: [{command: c}]}]`)
		for _, st := range p.Steps[:4] {
			jobs, err := pipeline.Expand(st)
			Expect(err).NotTo(HaveOccurred())
			Expect(jobs).To(Equal([]pipeline.JobSpec{{Step: st}}))
		}
		Expect(pipeline.Expand(p.Steps[4])).To(BeEmpty())
	})

	It("refuses a matrix of 51 combinations, naming the 50-job limit", func() {
		values := make([]string, 17)
		for i := range values {
			values[i] = fmt.Sprint(i)
		}
		errs := expandErrors("steps: [{command: a, matrix: {setup: {a: [x, y, z], b: [" + strings.Join(values, ",") + "]}}}]")
		Expect(errs.Error()).To(Equal("matrix: makes 51 jobs, over Buildkite's limit of 50 per step"))
	})
})

var _ = Describe("Validate, of a matrix", labels, func() {
	BeforeEach(func() { testsupport.ForbidNetwork() })

	It("refuses a matrix and parallelism on one step", func() {
		Expect(paths(validate(`steps: [{command: a, parallelism: 2, matrix: [x, y]}]`, pipeline.Build{}))).To(Equal([]string{"steps[0].parallelism"}))
	})

	It("refuses a matrix over the documented dimension, value, element and adjustment limits", func() {
		dims := make([]string, 7)
		for i := range dims {
			dims[i] = fmt.Sprintf("d%d: [x]", i)
		}
		Expect(validate("steps: [{command: a, matrix: {setup: {"+strings.Join(dims, ", ")+"}}}]", pipeline.Build{}).Error()).
			To(Equal("steps[0].matrix.setup: has 7 dimensions, over Buildkite's limit of 6"))

		values := make([]string, 26)
		for i := range values {
			values[i] = fmt.Sprint(i)
		}
		Expect(validate("steps: [{command: a, matrix: {setup: {os: ["+strings.Join(values, ",")+"]}}}]", pipeline.Build{}).Error()).
			To(Equal("steps[0].matrix.setup.os: has 26 values, over Buildkite's limit of 25 per dimension"))

		long := strings.Repeat("x", 129)
		Expect(paths(validate(`steps: [{command: a, matrix: {setup: {`+long+`: [`+long+`]}, adjustments: [{with: {`+long+`: `+long+`2}}]}}]`, pipeline.Build{}))).
			To(Equal([]string{"steps[0].matrix.setup." + long, "steps[0].matrix.setup." + long + "[0]", "steps[0].matrix.adjustments[0].with." + long}))

		adjustments := make([]string, 13)
		for i := range adjustments {
			adjustments[i] = fmt.Sprintf("{with: {os: v%d}}", i)
		}
		Expect(validate("steps: [{command: a, matrix: {setup: {os: [x]}, adjustments: ["+strings.Join(adjustments, ",")+"]}}]", pipeline.Build{}).Error()).
			To(Equal("steps[0].matrix.adjustments: has 13 adjustments, over Buildkite's limit of 12"))
	})

	It("refuses a token naming no dimension where the agent substitutes though Thresh doesn't", func() {
		Expect(paths(validate(`steps: [{command: a, artifact_paths: ["{{matrix.nope}}"], secrets: ["{{matrix.os}}", "{{matrix.nope}}"], matrix: {setup: {os: [a]}}}]`, pipeline.Build{}))).
			To(Equal([]string{"steps[0].artifact_paths[0]", "steps[0].secrets[1].environment_variable", "steps[0].secrets[1].key"}))
	})

	It("takes a dimension with no values when adjustments add its combinations", func() {
		Expect(validate(`steps: [{command: a, matrix: {setup: {os: []}, adjustments: [{with: {os: x}}]}}]`, pipeline.Build{})).To(BeEmpty())
		Expect(commands(expand(`steps: [{command: "t {{matrix.os}}", matrix: {setup: {os: []}, adjustments: [{with: {os: x}}]}}]`))).To(Equal([]string{"t x"}))
	})

	It("refuses parallelism on a wait, block or input step, and takes it on a trigger", func() {
		Expect(paths(validate(`steps: [{wait: ~, parallelism: 3}, {block: b, parallelism: 2}, {trigger: t, parallelism: 2}]`, pipeline.Build{}))).
			To(Equal([]string{"steps[0].parallelism", "steps[1].parallelism"}))
		Expect(expandErrors(`steps: [{wait: ~, parallelism: 3}]`).Error()).To(Equal("parallelism: can't be set on a wait step, which makes one job"))
	})

	It("refuses concurrency on a trigger step, which runs no agent to hold a slot", func() {
		Expect(validate(`steps: [{trigger: t, concurrency: 1, concurrency_group: g}]`, pipeline.Build{}).Error()).
			To(Equal("steps[0].concurrency: can't be set on a trigger step, which runs no agent"))
		Expect(validate(`steps: [{trigger: t, retry: {automatic: true}}]`, pipeline.Build{})).To(BeEmpty(), "a trigger step's job may be retried")
	})

	It("refuses an adjustment that doesn't name exactly the setup's dimensions", func() {
		Expect(validate(`steps: [{command: a, matrix: {setup: {os: [x], arch: [y]}, adjustments: [{with: {os: x}, skip: true}]}}]`, pipeline.Build{}).Error()).
			To(Equal(`steps[0].matrix.adjustments[0].with: names the dimensions "os", but an adjustment names exactly the setup's: "arch", "os"`))
	})

	It("refuses a token naming no dimension, wherever matrix values substitute", func() {
		Expect(paths(validate(`
steps:
  - label: "{{matrix}}"
    command: "{{matrix.arch}}"
    env: {A: "{{matrix.os}} {{matrix.oss}}"}
    plugins: [{"docker#v1": {image: "{{ matrix.x }}"}}]
    matrix: {setup: {os: [linux]}}
`, pipeline.Build{}))).To(Equal([]string{"steps[0].label", "steps[0].command", "steps[0].env.A", "steps[0].plugins[0].github.com/buildkite-plugins/docker-buildkite-plugin#v1.image"}))
	})
})

var _ = Describe("Parse, of a matrix adjustment", labels, func() {
	It("refuses an attribute other than skip and soft_fail", func() {
		Expect(parseErrors(`steps: [{command: a, matrix: {setup: {os: [x]}, adjustments: [{with: {os: x}, timeout_in_minutes: 3}]}}]`).Error()).
			To(Equal("steps[0].matrix.adjustments[0].timeout_in_minutes: isn't an adjustment attribute; an adjustment changes only skip and soft_fail"))
	})
})

var _ = Describe("the matrix fixtures from Buildkite's documentation", labels, func() {
	BeforeEach(func() { testsupport.ForbidNetwork() })

	It("each expand into their golden jobs", func() {
		fixtures, err := filepath.Glob("testdata/matrix/*.yaml")
		Expect(err).NotTo(HaveOccurred())
		Expect(fixtures).NotTo(BeEmpty())
		for _, fixture := range fixtures {
			src, err := os.ReadFile(fixture)
			Expect(err).NotTo(HaveOccurred())
			got, err := pipeline.ExpandGolden(src)
			Expect(err).NotTo(HaveOccurred(), fixture)
			want, err := os.ReadFile(strings.TrimSuffix(fixture, ".yaml") + ".golden.json")
			Expect(err).NotTo(HaveOccurred(), fixture)
			Expect(string(got)).To(Equal(string(want)), fixture)
		}
	})
})
