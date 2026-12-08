// Command citecheck checks that every figure in docs/capacity.md's
// analysis carries its source, by the convention the document's header
// states, and prints each one that doesn't. It exits 1 when any doesn't.
//
//	go run ./internal/tools/citecheck
package main

import (
	"fmt"
	"os"
	"regexp"
	"slices"
	"strings"
)

// Sections are the analysis sections docs/capacity.md must have, whose
// figures need sources; the rest of the document isn't checked.
var Sections = []string{
	"Workload model",
	"Bottlenecks",
	"Headroom",
	"Quota requests",
	"Idle cost",
	"Running cost",
	"Measurement plan",
}

// Problem is one place where the convention isn't kept.
type Problem struct {
	Line int
	Text string
	Why  string
}

func (p Problem) String() string { return fmt.Sprintf("line %d: %s: %s", p.Line, p.Why, p.Text) }

var (
	codeSpan    = regexp.MustCompile("`[^`]*`")
	link        = regexp.MustCompile(`\]\(([^)\s]*)\)`)
	footnoteRef = regexp.MustCompile(`\[\^([^\]\s]+)\]`)
	footnoteDef = regexp.MustCompile(`^\[\^([^\]\s]+)\]:\s*(.*)$`)
	awsURL      = regexp.MustCompile(`https://(docs\.aws\.amazon\.com|aws\.amazon\.com)/\S+`)
	readOn      = regexp.MustCompile(`\bread \d{4}-\d{2}-\d{2}\b`)
	digit       = regexp.MustCompile(`[0-9]`)
	separator   = regexp.MustCompile(`^\|?[\s:|-]+\|?$`)
)

// Check checks doc, the text of docs/capacity.md, and anchors, the
// headings' anchors of docs/load/report.md. In Sections, a line that
// states a figure, a digit outside code spans and links, must cite: a
// footnote whose definition names an AWS page and the date it was read,
// a link into docs/load/report.md at one of anchors, a link to another
// document or source file of the repository, or a formula, a code span
// holding "=".
func Check(doc string, anchors []string) []Problem {
	lines := strings.Split(doc, "\n")
	var problems []Problem
	defs := map[string]string{}
	for i, l := range lines {
		if m := footnoteDef.FindStringSubmatch(l); m != nil {
			defs[m[1]] = m[2]
			if !awsURL.MatchString(m[2]) || !readOn.MatchString(m[2]) {
				problems = append(problems, Problem{i + 1, l, "a source names no AWS page with the date it was read"})
			}
		}
	}
	seen := map[string]bool{}
	section, fenced := "", false
	for i, l := range lines {
		t := strings.TrimSpace(l)
		if strings.HasPrefix(t, "```") {
			fenced = !fenced
			continue
		}
		if fenced {
			continue
		}
		if h, ok := strings.CutPrefix(t, "## "); ok {
			section = h
			seen[h] = true
			continue
		}
		if !slices.Contains(Sections, section) || strings.HasPrefix(t, "#") || footnoteDef.MatchString(t) || separator.MatchString(t) {
			continue
		}
		for _, m := range footnoteRef.FindAllStringSubmatch(t, -1) {
			if _, ok := defs[m[1]]; !ok {
				problems = append(problems, Problem{i + 1, l, "footnote " + m[1] + " has no definition"})
			}
		}
		for _, m := range link.FindAllStringSubmatch(t, -1) {
			if path, anchor, ok := strings.Cut(m[1], "#"); ok && strings.HasSuffix(path, "load/report.md") && !slices.Contains(anchors, anchor) {
				problems = append(problems, Problem{i + 1, l, "the report has no heading " + anchor})
			}
		}
		if !digit.MatchString(bare(t)) || cites(t) {
			continue
		}
		problems = append(problems, Problem{i + 1, l, "a figure with no source"})
	}
	for _, s := range Sections {
		if !seen[s] {
			problems = append(problems, Problem{0, "## " + s, "missing section"})
		}
	}
	return problems
}

// bare is l without its code spans, link targets and footnote
// references, the parts a digit in which states no figure.
func bare(l string) string {
	l = codeSpan.ReplaceAllString(l, "")
	l = link.ReplaceAllString(l, "]")
	return footnoteRef.ReplaceAllString(l, "")
}

// cites reports whether l carries a source of one of the kinds Check
// takes.
func cites(l string) bool {
	if footnoteRef.MatchString(l) {
		return true
	}
	for _, m := range link.FindAllStringSubmatch(l, -1) {
		if path, _, _ := strings.Cut(m[1], "#"); path != "" && !strings.Contains(path, "://") {
			return true
		}
	}
	for _, c := range codeSpan.FindAllString(l, -1) {
		if strings.Contains(c, "=") {
			return true
		}
	}
	return false
}

// Anchors are the anchors of markdown's headings, as GitHub makes them:
// lower case, punctuation dropped, spaces as hyphens.
func Anchors(markdown string) []string {
	var out []string
	for l := range strings.Lines(markdown) {
		t := strings.TrimSpace(l)
		if !strings.HasPrefix(t, "#") {
			continue
		}
		h := strings.ToLower(strings.TrimSpace(strings.TrimLeft(t, "#")))
		var b strings.Builder
		for _, r := range h {
			switch {
			case r == ' ':
				b.WriteRune('-')
			case r == '-' || r == '_' || r >= 'a' && r <= 'z' || r >= '0' && r <= '9':
				b.WriteRune(r)
			}
		}
		out = append(out, b.String())
	}
	return out
}

func main() {
	doc, err := os.ReadFile("docs/capacity.md")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	report, err := os.ReadFile("docs/load/report.md")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	problems := Check(string(doc), Anchors(string(report)))
	for _, p := range problems {
		fmt.Println(p)
	}
	if len(problems) > 0 {
		os.Exit(1)
	}
}
