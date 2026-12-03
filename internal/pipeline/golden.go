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
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(p); err != nil {
		return nil, err
	}
	return b.Bytes(), nil
}
