package testsupport

import "strings"

// Uploaded wraps the pipeline yaml in a step that uploads it with
// buildkite-agent pipeline upload, which takes the step attributes a
// submission refuses (internal/domain/build/submit.go, supported).
func Uploaded(yaml string) string {
	var b strings.Builder
	b.WriteString("steps:\n  - label: upload\n    command: |\n      buildkite-agent pipeline upload --no-interpolation <<'THRESH_M2'\n")
	for line := range strings.Lines(yaml) {
		b.WriteString("      " + line)
	}
	b.WriteString("      THRESH_M2\n")
	return b.String()
}
