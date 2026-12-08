// Package compat reads the protocol compatibility matrix,
// docs/compatibility/matrix.yaml, and checks it against the operations of
// docs/specs/coverage-manifest.yaml, so no operation of the agent protocol
// goes without a decision (R6).
package compat

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"go.yaml.in/yaml/v3"
)

// Dispositions returns what Thresh may do with an operation;
// docs/compatibility/README.md says what each means.
func Dispositions() []string {
	return []string{"supported", "excluded", "external", "experimental", "third-party", "inapplicable"}
}

// Entry is one operation's row of the matrix.
type Entry struct {
	ID          string   `yaml:"id"`
	Disposition string   `yaml:"disposition"`
	Milestone   string   `yaml:"milestone"`
	Owner       string   `yaml:"owner"`
	Reason      string   `yaml:"reason"`
	Note        string   `yaml:"note"`
	Tests       []string `yaml:"tests"`
}

// Matrix is the compatibility matrix.
type Matrix struct {
	Operations []Entry `yaml:"operations"`
}

// Manifest is the part of the coverage manifest the matrix answers to.
type Manifest struct {
	Operations []Operation `yaml:"operations"`
}

// Operation is one operation of the coverage manifest: its ID and the
// credential kinds it takes.
type Operation struct {
	ID         string      `yaml:"id"`
	Credential Credentials `yaml:"credential"`
}

// Credentials are the credential kinds an operation takes, which the
// manifest gives as one kind or a list of them.
type Credentials []string

// UnmarshalYAML reads one kind or a list of kinds.
func (c *Credentials) UnmarshalYAML(n *yaml.Node) error {
	if n.Kind == yaml.ScalarNode {
		*c = Credentials{n.Value}
		return nil
	}
	var list []string
	if err := n.Decode(&list); err != nil {
		return err
	}
	*c = list
	return nil
}

// JobToken is the credential kind of a job's token.
const JobToken = "job-access-token"

// Supported returns the IDs of the manifest's operations that take a
// credential of kind and whose disposition in m is supported, in the
// manifest's order.
func Supported(manifest Manifest, m Matrix, kind string) []string {
	supported := map[string]bool{}
	for _, e := range m.Operations {
		supported[e.ID] = e.Disposition == "supported"
	}
	var out []string
	for _, op := range manifest.Operations {
		if supported[op.ID] && slices.Contains(op.Credential, kind) {
			out = append(out, op.ID)
		}
	}
	return out
}

// IDs returns the manifest's operation IDs in order.
func (m Manifest) IDs() []string {
	ids := make([]string, len(m.Operations))
	for i, op := range m.Operations {
		ids[i] = op.ID
	}
	return ids
}

// LoadMatrix reads the matrix, refusing a field it doesn't define, so a
// misspelt one fails rather than vanishing.
func LoadMatrix(path string) (Matrix, error) {
	var m Matrix
	return m, load(path, &m, true)
}

// LoadManifest reads the coverage manifest's operation IDs and
// credentials, ignoring its other fields.
func LoadManifest(path string) (Manifest, error) {
	var m Manifest
	return m, load(path, &m, false)
}

func load(path string, v any, strict bool) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	dec := yaml.NewDecoder(f)
	dec.KnownFields(strict)
	if err := dec.Decode(v); err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	return nil
}

var milestone = regexp.MustCompile(`^M[1-5]$`)

// E2EDir holds the specs that run the real pinned agent; a tests entry
// elsewhere is a conformance spec (R6, R7).
const E2EDir = "test/e2e/"

// specCitation finds the docs/specs/ files a reason cites.
var specCitation = regexp.MustCompile(`docs/specs/[0-9A-Za-z._-]+\.md`)

// Check reports every way the matrix fails the manifest: an operation
// either lists that the other lacks, an entry out of the manifest's order or
// repeated, a disposition outside Dispositions(), a milestone outside M1 to
// M5, an empty owner, a supported entry without both a conformance and an
// e2e tests entry, a non-supported entry whose reason cites no docs/specs/
// file that exists under root, and a tests entry that doesn't name a spec
// (checkTest).
func Check(m Matrix, manifest Manifest, root string) error {
	var errs []error
	ids := manifest.IDs()
	seen := map[string]bool{}
	var order []string
	for _, e := range m.Operations {
		if seen[e.ID] {
			errs = append(errs, fmt.Errorf("%s: listed twice", e.ID))
			continue
		}
		seen[e.ID] = true
		if !slices.Contains(ids, e.ID) {
			errs = append(errs, fmt.Errorf("%s: not an operation of the manifest", e.ID))
			continue
		}
		order = append(order, e.ID)
		errs = append(errs, checkEntry(e, root)...)
	}
	for _, id := range ids {
		if !seen[id] {
			errs = append(errs, fmt.Errorf("%s: in the manifest but not the matrix", id))
		}
	}
	inManifestOrder := slices.DeleteFunc(slices.Clone(ids), func(id string) bool { return !seen[id] })
	if len(errs) == 0 && !slices.Equal(order, inManifestOrder) {
		errs = append(errs, errors.New("the matrix isn't in the manifest's order"))
	}
	return errors.Join(errs...)
}

func checkEntry(e Entry, root string) []error {
	var errs []error
	fail := func(format string, args ...any) {
		errs = append(errs, fmt.Errorf("%s: "+format, append([]any{e.ID}, args...)...))
	}
	if !slices.Contains(Dispositions(), e.Disposition) {
		fail("disposition %q isn't one of %v", e.Disposition, Dispositions())
	}
	if !milestone.MatchString(e.Milestone) {
		fail("milestone %q isn't M1 to M5", e.Milestone)
	}
	if e.Owner == "" {
		fail("has no owner")
	}
	for _, t := range e.Tests {
		if err := checkTest(e.ID, t, root); err != nil {
			fail("tests entry %q: %v", t, err)
		}
	}
	if e.Disposition == "supported" {
		var conformance, e2e bool
		for _, t := range e.Tests {
			if strings.HasPrefix(t, E2EDir) {
				e2e = true
			} else {
				conformance = true
			}
		}
		if !conformance {
			fail("is supported but names no conformance spec outside %s", E2EDir)
		}
		if !e2e {
			fail("is supported but names no e2e spec in %s, run with the real agent", E2EDir)
		}
		return errs
	}
	if e.Reason == "" {
		fail("is %s but gives no reason", e.Disposition)
		return errs
	}
	cited := specCitation.FindAllString(e.Reason, -1)
	if len(cited) == 0 {
		fail("reason cites no docs/specs/ file")
	}
	for _, c := range cited {
		if _, err := os.Stat(filepath.Join(root, c)); err != nil {
			fail("reason cites %s, which doesn't exist", c)
		}
	}
	return errs
}

// checkTest checks a tests entry, `<spec file>: <spec description>`: the
// file exists under root, holds the description, and labels a spec with
// the operation (testsupport.Op), so its label filter runs the spec.
func checkTest(id, entry, root string) error {
	file, description, ok := strings.Cut(entry, ": ")
	if !ok || description == "" {
		return errors.New("isn't <spec file>: <spec description>")
	}
	src, err := os.ReadFile(filepath.Join(root, file))
	if err != nil {
		return err
	}
	switch {
	case !strings.Contains(string(src), description):
		return fmt.Errorf("%s has no spec described so", file)
	case !strings.Contains(string(src), fmt.Sprintf("Op(%q)", id)):
		return fmt.Errorf("%s labels no spec op:%s", file, id)
	}
	return nil
}
