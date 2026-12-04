package cond_test

import (
	"errors"
	"math"
	"strings"
	"syscall"
	"time"

	"github.com/buildkite/interpolate"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/pipeline/cond"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// page is the Buildkite page the examples come from, at buildkite/docs
// b116c8fd.
const page = "conditionals.md"

// uploaded is the expression as the agent's `pipeline upload` sends it:
// the page writes examples as they appear in pipeline.yml, where \$ and $$
// escape the $ that interpolation would otherwise expand.
func uploaded(expr string) string {
	GinkgoHelper()
	out, err := interpolate.Interpolate(interpolate.NewSliceEnv(nil), expr)
	Expect(err).NotTo(HaveOccurred())
	return out
}

type example struct {
	scope cond.Scope
	vars  map[string]any
	envs  map[string]string
	want  bool
}

func eval(expr string, ex example) (bool, error) {
	e, err := cond.Parse(uploaded(expr), cond.Options{Scope: ex.scope})
	if err != nil {
		return false, err
	}
	return e.Eval(cond.MapContext{Vars: ex.vars, Envs: ex.envs})
}

var labels = Label(testsupport.Unit, testsupport.Req(30), testsupport.Op("pipeline.upload"))

var _ = Describe("the examples on Buildkite's conditionals page", labels, func() {
	DescribeTable("evaluate as the page says",
		func(expr string, cases ...example) {
			for _, c := range cases {
				got, err := eval(expr, c)
				Expect(err).NotTo(HaveOccurred())
				Expect(got).To(Equal(c.want), "%q with %v %v", expr, c.vars, c.envs)
			}
		},
		Entry(page+` "Conditionals in pipelines" L13: pull requests targeting main`,
			`build.pull_request.base_branch == "main"`,
			example{vars: map[string]any{"build.pull_request.base_branch": "main"}, want: true},
			example{vars: map[string]any{"build.pull_request.base_branch": nil}, want: false}),
		Entry(page+` "Conditionals in steps" L32: unless the message says skip tests`,
			`build.message !~ /skip tests/`,
			example{vars: map[string]any{"build.message": "fix the parser"}, want: true},
			example{vars: map[string]any{"build.message": "docs, skip tests"}, want: false}),
		Entry(page+` "Conditionals in steps" L44: quoted so YAML keeps the !`,
			`!build.pull_request.draft`,
			example{vars: map[string]any{"build.pull_request.draft": true}, want: false},
			example{vars: map[string]any{"build.pull_request.draft": false}, want: true},
			example{vars: map[string]any{"build.pull_request.draft": nil}, want: true}),
		Entry(page+` "Conditionals in steps" L54: multi-line with comments`,
			"// Do not run when the message contains \"skip tests\"\n//   and\n// Only run on feature branches\nbuild.message !~ /skip tests/ &&\n  build.branch =~ /^feature\\//\n",
			example{vars: map[string]any{"build.message": "add a flag", "build.branch": "feature/flag"}, want: true},
			example{vars: map[string]any{"build.message": "add a flag", "build.branch": "main"}, want: false},
			example{vars: map[string]any{"build.message": "skip tests", "build.branch": "feature/flag"}, want: false}),
		Entry(page+` "Conditional notifications" L101: only when the build passed`,
			`build.state == "passed"`,
			example{scope: cond.NotificationScope, vars: map[string]any{"build.state": "passed"}, want: true},
			example{scope: cond.NotificationScope, vars: map[string]any{"build.state": "failed"}, want: false}),
		Entry(page+` "Conditionally running plugins with group steps" L114: when a secret is set`,
			`build.env("DOCKER_PASSWORD") != null`,
			example{envs: map[string]string{"DOCKER_PASSWORD": "hunter2"}, want: true},
			example{envs: map[string]string{}, want: false}),
		Entry(page+` "Operator syntax" L212: a branch ending in /feature, $ escaped`,
			`build.branch =~ /\/feature$$/`,
			example{vars: map[string]any{"build.branch": "team/feature"}, want: true},
			example{vars: map[string]any{"build.branch": "team/feature/x"}, want: false}),
		Entry(page+` "Operator syntax" L217: excluding release candidates`,
			`build.branch =~ /^release/ && build.branch !~ /-rc$$/`,
			example{vars: map[string]any{"build.branch": "release-2.1"}, want: true},
			example{vars: map[string]any{"build.branch": "release-2.1-rc"}, want: false}),
		Entry(page+` "Operator syntax" table: integers, both quotes, literals, parentheses, prefixes and comments`,
			"// This is a comment\n(build.number == 12345 && build.branch != 'feature-branch' && build.tag != \"feature-branch\") && !false && true != null",
			example{vars: map[string]any{"build.number": 12345, "build.branch": "main", "build.tag": nil}, want: true},
			example{vars: map[string]any{"build.number": 1, "build.branch": "main"}, want: false}),
		Entry(page+` "Operator syntax" table: the regular expression /^v1\.0/`,
			`build.tag =~ /^v1\.0/`,
			example{vars: map[string]any{"build.tag": "v1.0.3"}, want: true},
			example{vars: map[string]any{"build.tag": "v1x0"}, want: false}),
		Entry(page+` "Example expressions" L552: main or production`,
			`build.branch == "main" || build.branch == "production"`,
			example{vars: map[string]any{"build.branch": "production"}, want: true},
			example{vars: map[string]any{"build.branch": "staging"}, want: false}),
		Entry(page+` "Example expressions" L558: not production`,
			`build.branch != "production"`,
			example{vars: map[string]any{"build.branch": "main"}, want: true},
			example{vars: map[string]any{"build.branch": "production"}, want: false}),
		Entry(page+` "Example expressions" L564: starting with features/`,
			`build.branch =~ /^features\//`,
			example{vars: map[string]any{"build.branch": "features/login"}, want: true},
			example{vars: map[string]any{"build.branch": "fix/features/login"}, want: false}),
		Entry(page+` "Example expressions" L570: ending with /release-123`,
			`build.branch =~ /\/release-123\$/`,
			example{vars: map[string]any{"build.branch": "feature/release-123"}, want: true},
			example{vars: map[string]any{"build.branch": "feature/release-1234"}, want: false}),
		Entry(page+` "Example expressions" L576: building a tag`,
			`build.tag != null`,
			example{vars: map[string]any{"build.tag": "v1.0"}, want: true},
			example{vars: map[string]any{"build.tag": nil}, want: false}),
		Entry(page+` "Example expressions" L583: a tag like v1.0, using the tag variable`,
			"// Using the tag variable\nbuild.tag =~ /^v[0-9]+\\.0\\$/",
			example{vars: map[string]any{"build.tag": "v12.0"}, want: true},
			example{vars: map[string]any{"build.tag": "v12.1"}, want: false},
			example{vars: map[string]any{"build.tag": nil}, want: false}),
		Entry(page+` "Example expressions" L586: a tag like v1.0, using the env function`,
			"// Using the env function\nbuild.env(\"BUILDKITE_TAG\") =~ /^v[0-9]+\\.0\\$/",
			example{envs: map[string]string{"BUILDKITE_TAG": "v3.0"}, want: true},
			example{envs: map[string]string{}, want: false}),
		Entry(page+` "Example expressions" L592: no [skip tests], case insensitive`,
			`build.message !~ /\[skip tests\]/i`,
			example{vars: map[string]any{"build.message": "fix [SKIP TESTS]"}, want: false},
			example{vars: map[string]any{"build.message": "fix skip tests"}, want: true}),
		Entry(page+` "Example expressions" L598: created from a schedule`,
			`build.source == "schedule"`,
			example{vars: map[string]any{"build.source": "schedule"}, want: true},
			example{vars: map[string]any{"build.source": "webhook"}, want: false}),
		Entry(page+` "Example expressions" L604: a custom environment variable`,
			`build.env("CUSTOM_ENVIRONMENT_VARIABLE") == "value"`,
			example{envs: map[string]string{"CUSTOM_ENVIRONMENT_VARIABLE": "value"}, want: true},
			example{envs: map[string]string{"CUSTOM_ENVIRONMENT_VARIABLE": "other"}, want: false}),
		Entry(page+` "Example expressions" L610: the creator is in the deploy team`,
			`build.creator.teams includes "deploy"`,
			example{vars: map[string]any{"build.creator.teams": []string{"web", "deploy"}}, want: true},
			example{vars: map[string]any{"build.creator.teams": []string{"web"}}, want: false},
			example{vars: map[string]any{"build.creator.teams": nil}, want: false}),
		Entry(page+` "Example expressions" L616: non-draft pull requests`,
			`!build.pull_request.draft`,
			example{vars: map[string]any{"build.pull_request.draft": true}, want: false},
			example{vars: map[string]any{"build.pull_request.draft": false}, want: true}),
		Entry(`command_step.md "Command step attributes" L165: the if attribute's example`,
			`build.message != "skip me"`,
			example{vars: map[string]any{"build.message": "ship it"}, want: true},
			example{vars: map[string]any{"build.message": "skip me"}, want: false}),
		Entry(page+` "Example expressions" L622: merge queue builds targeting main`,
			`build.merge_queue.base_branch == "main"`,
			example{vars: map[string]any{"build.merge_queue.base_branch": "main"}, want: true},
			example{vars: map[string]any{"build.merge_queue.base_branch": nil}, want: false}),
	)
})

var _ = Describe("evaluating", labels, func() {
	It("runs the scenario: build.branch is main and the message doesn't say skip", func() {
		e, err := cond.Parse(`build.branch == "main" && build.message !~ /skip/`, cond.Options{})
		Expect(err).NotTo(HaveOccurred())
		Expect(e.Eval(cond.MapContext{Vars: map[string]any{"build.branch": "main", "build.message": "ship it"}})).To(BeTrue())
	})

	It("short-circuits, and treats only false and null as false", func() {
		for expr, want := range map[string]bool{
			`build.tag || build.branch`:   true,
			`build.tag && build.branch`:   false,
			`!""`:                         false,
			`!0`:                          false,
			`[] && true`:                  true,
			`null == null`:                true,
			`1 == "1"`:                    false,
			`["a", 1] == ["a", 1]`:        true,
			`["a", 1] includes 1`:         true,
			`(true || false) && !(false)`: true,
		} {
			e, err := cond.Parse(expr, cond.Options{})
			Expect(err).NotTo(HaveOccurred(), expr)
			Expect(e.Eval(cond.MapContext{Vars: map[string]any{"build.branch": "main"}})).To(Equal(want), expr)
		}
	})

	It("refuses a value of the wrong type at evaluation, with its column", func() {
		e, err := cond.Parse(`build.env(build.number) == "x"`, cond.Options{})
		Expect(err).NotTo(HaveOccurred())
		_, err = e.Eval(cond.MapContext{Vars: map[string]any{"build.number": 3}})
		var ee *cond.EvalError
		Expect(errors.As(err, &ee)).To(BeTrue(), "%v", err)
		Expect(ee.Column).To(Equal(1))
		Expect(ee.Message).To(ContainSubstring("takes a string, not an integer"))
	})
})

var _ = Describe("parse errors", labels, func() {
	DescribeTable("name their kind, line and column",
		func(expr string, kind cond.Kind, line, column int, message string) {
			_, err := cond.Parse(expr, cond.Options{})
			var pe *cond.ParseError
			Expect(errors.As(err, &pe)).To(BeTrue(), "%v", err)
			Expect(pe.Kind).To(Equal(kind), pe.Error())
			Expect([]int{pe.Line, pe.Column}).To(Equal([]int{line, column}), pe.Error())
			Expect(pe.Message).To(ContainSubstring(message))
		},
		Entry("an unknown variable", `build.branch == "main" && build.nope`, cond.UnknownVariable, 1, 27, "build.nope"),
		Entry("a variable only notifications have", `build.state == "passed"`, cond.UnknownVariable, 1, 1, "build.state"),
		Entry("an unknown function", `build.envs("A")`, cond.UnknownVariable, 1, 1, "build.envs is not a function"),
		Entry("an unclosed string", `build.branch == "main`, cond.UnclosedString, 1, 17, "no closing"),
		Entry("an unclosed string on its line", "build.branch == 'main\n|| true", cond.UnclosedString, 1, 17, "end of the line"),
		Entry("an invalid regex", `build.branch =~ /(unclosed/`, cond.InvalidRegex, 1, 17, "missing closing )"),
		Entry("an unclosed regex", "true &&\n  build.branch =~ /main", cond.InvalidRegex, 2, 19, "no closing /"),
		Entry("lookahead", `build.branch =~ /^(?=release)/`, cond.InvalidRegex, 1, 17, "invalid or unsupported Perl syntax"),
		Entry("a backreference", `build.branch =~ /(a)\1/`, cond.InvalidRegex, 1, 17, "invalid escape sequence"),
		Entry("a possessive quantifier", `build.branch =~ /a*+/`, cond.InvalidRegex, 1, 17, "invalid nested repetition"),
		Entry("a named group", `build.branch =~ /(?P<v>v1)/`, cond.InvalidRegex, 1, 17, "named groups are unsupported"),
		Entry("a repetition count over 100", `build.branch =~ /a{101}/`, cond.InvalidRegex, 1, 17, "repetition counts over 100"),
		Entry("a flag other than i", `build.branch =~ /main/m`, cond.InvalidRegex, 1, 17, "unsupported flag"),
		Entry("a regex on the left", `/main/ =~ build.branch`, cond.Syntax, 1, 1, `unexpected character "/"`),
		Entry("a string where a regex goes", `build.branch =~ "main"`, cond.Syntax, 1, 17, "regular expression literal"),
		Entry("matching an integer", `build.number =~ /1/`, cond.TypeMismatch, 1, 14, "build.number is an integer"),
		Entry("includes on a string", `build.branch includes "a"`, cond.TypeMismatch, 1, 14, "build.branch is a string"),
		Entry("a chained comparison", `build.branch == "a" == true`, cond.Syntax, 1, 21, "don't chain"),
		Entry("a dangling operator", `build.branch ==`, cond.Syntax, 1, 16, "expected a value"),
		Entry("a trailing value", `true false`, cond.Syntax, 1, 6, "expected an operator"),
		Entry("an unknown character", `build.branch = "main"`, cond.Syntax, 1, 14, `unexpected character "="`),
		Entry("a match on a comparison, ! binding tighter", `!build.branch =~ /x/`, cond.TypeMismatch, 1, 15, "is a boolean"),
		Entry("includes on build.env", `build.env("A") includes 1`, cond.TypeMismatch, 1, 16, "build.env(...) is a string"),
		Entry("a pattern starting with // that isn't closed", `build.branch =~ // c`, cond.Syntax, 1, 20, "expected an operator"),
		Entry("a pattern that compiles too large", "build.message =~ /"+strings.Repeat(`\pL{100}`, 20)+"/", cond.InvalidRegex, 1, 18, "instructions, over the limit of 1000"),
		Entry("a column counted in characters", `"é" == build.nope`, cond.UnknownVariable, 1, 8, "build.nope"),
	)
})

var _ = Describe("bounds", labels, func() {
	It("refuses an expression over the configured length", func() {
		_, err := cond.Parse(`build.branch == "main"`, cond.Options{MaxLength: 10})
		var pe *cond.ParseError
		Expect(errors.As(err, &pe)).To(BeTrue())
		Expect(pe.Kind).To(Equal(cond.TooLong))
		_, err = cond.Parse(strings.Repeat(" ", cond.DefaultMaxLength+1), cond.Options{})
		Expect(errors.As(err, &pe)).To(BeTrue())
		Expect(pe.Kind).To(Equal(cond.TooLong))
	})

	It("refuses nesting deeper than MaxDepth", func() {
		_, err := cond.Parse(strings.Repeat("(", cond.MaxDepth+1)+"true"+strings.Repeat(")", cond.MaxDepth+1), cond.Options{})
		var pe *cond.ParseError
		Expect(errors.As(err, &pe)).To(BeTrue())
		Expect(pe.Kind).To(Equal(cond.TooDeep))
		_, err = cond.Parse(strings.Repeat("!", cond.MaxDepth+1)+"true", cond.Options{})
		Expect(errors.As(err, &pe)).To(BeTrue())
	})

	It("reads // right after =~ as an empty pattern, and a ] first in a class as a literal", func() {
		for expr, want := range map[string]bool{
			`build.branch =~ //`:         true,
			`build.branch =~ /[]/]/`:     true,
			`build.branch =~ /^[^]a]+$/`: false,
		} {
			e, err := cond.Parse(expr, cond.Options{})
			Expect(err).NotTo(HaveOccurred(), expr)
			Expect(e.Eval(cond.MapContext{Vars: map[string]any{"build.branch": "a/]"}})).To(Equal(want), expr)
		}
	})

	// Timed by growth in CPU time rather than by a wall-clock bound, which
	// a loaded machine breaks: linear growth makes four times the input
	// about four times slower, and quadratic sixteen. CPU time leaves out
	// time spent waiting for a core, and the sizes are timed in turn,
	// keeping the fastest of each, so a change in load reaches both.
	It("keeps a long match on the largest pattern it accepts linear in the input", func() {
		e, err := cond.Parse("build.message =~ /"+strings.Repeat(`\pL{100}`, 4)+"x/", cond.Options{})
		Expect(err).NotTo(HaveOccurred())
		cpu := func() time.Duration {
			var u syscall.Rusage
			Expect(syscall.Getrusage(syscall.RUSAGE_SELF, &u)).To(Succeed())
			return time.Duration(u.Utime.Nano() + u.Stime.Nano())
		}
		time1 := func(n int) time.Duration {
			ctx := cond.MapContext{Vars: map[string]any{"build.message": strings.Repeat("é", n)}}
			start := cpu()
			_, err := e.Eval(ctx)
			Expect(err).NotTo(HaveOccurred())
			return cpu() - start
		}
		small, large := time.Duration(math.MaxInt64), time.Duration(math.MaxInt64)
		for range 5 {
			small = min(small, time1(10000))
			large = min(large, time1(40000))
		}
		Expect(float64(large)/float64(small)).To(BeNumerically("<", 8), "%v of CPU for 10000 characters, %v for 40000", small, large)
	})

	It("refuses a pattern over 4096 bytes", func() {
		_, err := cond.Parse("build.branch =~ /"+strings.Repeat("a", 4097)+"/", cond.Options{MaxLength: 10000})
		var pe *cond.ParseError
		Expect(errors.As(err, &pe)).To(BeTrue())
		Expect(pe.Message).To(ContainSubstring("over 4096"))
	})

	It("matches in linear time with RE2, where a backtracking engine wouldn't finish", func() {
		e, err := cond.Parse(`build.message =~ /^(a+)+$/`, cond.Options{})
		Expect(err).NotTo(HaveOccurred())
		start := time.Now()
		ok, err := e.Eval(cond.MapContext{Vars: map[string]any{"build.message": strings.Repeat("a", 100000) + "!"}})
		Expect(err).NotTo(HaveOccurred())
		Expect(ok).To(BeFalse())
		Expect(time.Since(start)).To(BeNumerically("<", time.Second))
	})
})

var _ = Describe("MatchBranches", labels, func() {
	const branchPage = "branch_configuration.md"
	DescribeTable("matches as Buildkite's branch pattern examples say",
		func(patterns string, match, miss []string) {
			for _, b := range match {
				Expect(cond.MatchBranches(strings.Fields(patterns), b)).To(BeTrue(), "%q should match %q", patterns, b)
			}
			for _, b := range miss {
				Expect(cond.MatchBranches(strings.Fields(patterns), b)).To(BeFalse(), "%q should not match %q", patterns, b)
			}
		},
		Entry(branchPage+` "Pipeline-level branch filtering" L11: the pattern in the screenshot`, "main stable-* !unstable",
			[]string{"main", "stable-2"}, []string{"unstable", "feature"}),
		Entry(branchPage+` "Step-level branch filtering"`, "main feature/* !feature/beta release/*",
			[]string{"main", "feature/login", "release/v2"}, []string{"feature/beta", "staging"}),
		Entry(branchPage+` "Branch pattern examples": main`, "main", []string{"main"}, []string{"mainline", "x-main"}),
		Entry(branchPage+` "Branch pattern examples": !production`, "!production", []string{"main", "staging"}, []string{"production"}),
		Entry(branchPage+` "Branch pattern examples": main features/*`, "main features/*", []string{"main", "features/a", "features/a/b"}, []string{"feature/a"}),
		Entry(branchPage+` "Branch pattern examples": *-test`, "*-test", []string{"rails-update-test"}, []string{"rails-update-tests"}),
		Entry(branchPage+` "Branch pattern examples": stages/* !stages/production`, "stages/* !stages/production", []string{"stages/demo"}, []string{"stages/production", "main"}),
		Entry(branchPage+` "Branch pattern examples": v*.0`, "v*.0", []string{"v1.0", "v12.0"}, []string{"v1.1", "x1.0"}),
		Entry(branchPage+` "Branch pattern examples": v* !v1.*`, "v* !v1.*", []string{"v2.3"}, []string{"v1.1"}),
		Entry("the scenario: main release/* !release/old", "main release/* !release/old", []string{"release/v2"}, []string{"release/old"}),
		Entry("no patterns", "", []string{"anything"}, nil),
	)
})
