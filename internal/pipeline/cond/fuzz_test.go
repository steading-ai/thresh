package cond_test

import (
	"testing"

	"github.com/steading-ai/thresh/internal/pipeline/cond"
)

// FuzzParse feeds arbitrary expressions through Parse and Eval, which must
// return errors rather than panic.
func FuzzParse(f *testing.F) {
	for _, seed := range []string{
		`build.branch == "main" || build.branch == "production"`,
		"// c\nbuild.message !~ /skip tests/i &&\n  build.branch =~ /^feature\\//",
		`build.creator.teams includes "deploy"`,
		`build.env("BUILDKITE_TAG") =~ /^v[0-9]+\.0$/`,
		`!(build.pull_request.draft) && [1, "a", null] includes build.number`,
		`step.outcome == "passed" && build.state != 'failed'`,
	} {
		f.Add(seed)
	}
	ctx := cond.MapContext{
		Vars: map[string]any{
			"build.branch": "main", "build.message": "m", "build.number": 7, "build.tag": nil,
			"build.creator.teams": []string{"deploy"}, "build.pull_request.draft": false, "build.state": "passed",
		},
		Envs: map[string]string{"BUILDKITE_TAG": "v1.0"},
	}
	f.Fuzz(func(_ *testing.T, src string) {
		for _, scope := range []cond.Scope{cond.StepScope, cond.NotificationScope} {
			e, err := cond.Parse(src, cond.Options{Scope: scope})
			if err == nil {
				_, _ = e.Eval(ctx)
			}
		}
	})
}
