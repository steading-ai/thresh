package pipeline_test

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/steading-ai/thresh/internal/pipeline"
)

// FuzzParse feeds arbitrary documents, seeded with the fixtures, through
// Parse, Validate and Expand, which must return errors rather than panic.
func FuzzParse(f *testing.F) {
	fixtures, err := filepath.Glob("testdata/*.yaml")
	if err != nil {
		f.Fatal(err)
	}
	matrices, err := filepath.Glob("testdata/matrix/*.yaml")
	if err != nil {
		f.Fatal(err)
	}
	fixtures = append(fixtures, matrices...)
	for _, fixture := range fixtures {
		src, err := os.ReadFile(fixture)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(src)
	}
	f.Add([]byte(`steps: ["echo a", "wait", "echo b"]`))
	f.Add([]byte(`[{"command": 1, "depends_on": [{"step": null}], "matrix": {"setup": {"a": []}}}]`))
	f.Fuzz(func(_ *testing.T, src []byte) {
		p, err := pipeline.Parse(bytes.NewReader(src))
		if err != nil {
			return
		}
		_ = pipeline.Validate(p, pipeline.Build{})
		_ = pipeline.Jobs(p)
		var expandAll func([]*pipeline.Step)
		expandAll = func(steps []*pipeline.Step) {
			for _, st := range steps {
				_, _ = pipeline.Expand(st)
				if st.Group != nil {
					expandAll(st.Group.Steps)
				}
			}
		}
		expandAll(p.Steps)
	})
}
