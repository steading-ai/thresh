// Command pincheck fails when a Compose file names an image without an
// @sha256: digest, naming each such service. hk runs it on compose*.yaml
// (docs/adr/0007-local-emulation.md "Pinning and the offline rule").
//
//	go run ./internal/tools/pincheck compose.yaml [more.yaml ...]
package main

import (
	"fmt"
	"os"
	"regexp"
	"slices"

	"go.yaml.in/yaml/v3"
)

// digest is a reference pinned to an image manifest.
var digest = regexp.MustCompile(`@sha256:[0-9a-f]{64}$`)

// Unpinned returns, for one Compose file's contents, a message for each
// service whose image has no digest, in service order.
func Unpinned(file string, data []byte) ([]string, error) {
	var doc struct {
		Services map[string]struct {
			Image string `yaml:"image"`
		} `yaml:"services"`
	}
	if err := yaml.Unmarshal(data, &doc); err != nil {
		return nil, fmt.Errorf("%s: %w", file, err)
	}
	var names []string
	for name := range doc.Services {
		names = append(names, name)
	}
	slices.Sort(names)
	var out []string
	for _, name := range names {
		image := doc.Services[name].Image
		if image != "" && !digest.MatchString(image) {
			out = append(out, fmt.Sprintf("%s: service %s: image %q has no @sha256: digest", file, name, image))
		}
	}
	return out, nil
}

func main() {
	failed := false
	for _, file := range os.Args[1:] {
		data, err := os.ReadFile(file)
		if err != nil {
			fmt.Fprintln(os.Stderr, "pincheck:", err)
			os.Exit(2)
		}
		msgs, err := Unpinned(file, data)
		if err != nil {
			fmt.Fprintln(os.Stderr, "pincheck:", err)
			os.Exit(2)
		}
		for _, m := range msgs {
			fmt.Fprintln(os.Stderr, m)
			failed = true
		}
	}
	if failed {
		os.Exit(1)
	}
}
