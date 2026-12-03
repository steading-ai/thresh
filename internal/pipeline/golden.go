package pipeline

import (
	"bytes"
	"encoding/json"
)

// Golden returns the model of the pipeline document src as indented JSON,
// the form of the golden files under testdata.
func Golden(src []byte) ([]byte, error) {
	p, err := Parse(bytes.NewReader(src))
	if err != nil {
		return nil, err
	}
	return indented(p)
}

// ExpandedStep is one step's jobs in ExpandGolden's output.
type ExpandedStep struct {
	Path string    `json:"path"`
	Jobs []JobSpec `json:"jobs"`
}

// ExpandGolden returns the jobs every step of the pipeline document src
// makes, as indented JSON: the form of the golden files under
// testdata/matrix. It expands each step as Expand does, without
// validating the rest of the pipeline.
func ExpandGolden(src []byte) ([]byte, error) {
	p, err := Parse(bytes.NewReader(src))
	if err != nil {
		return nil, err
	}
	var out []ExpandedStep
	walk(p.Steps, func(path string, st, _ *Step) {
		if err != nil || st.Kind == KindGroup {
			return
		}
		var jobs []JobSpec
		if jobs, err = Expand(st); err == nil {
			out = append(out, ExpandedStep{Path: path, Jobs: jobs})
		}
	})
	if err != nil {
		return nil, err
	}
	return indented(out)
}

func indented(v any) ([]byte, error) {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return b.Bytes(), nil
}
