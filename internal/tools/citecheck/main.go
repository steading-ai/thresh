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
	"unicode"
)

// Sections are the analysis sections docs/capacity.md must have, whose
// figures need sources; the rest of the document isn't checked. The
// measurement plan's tolerances are its own, so it isn't one of them.
var Sections = []string{
	"Workload model",
	"Bottlenecks",
	"Headroom",
	"Quota requests",
	"Idle cost",
	"Running cost",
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
	awsURL      = regexp.MustCompile(`https://(docs\.aws\.amazon\.com|aws\.amazon\.com|pricing\.us-east-1\.amazonaws\.com)/\S+`)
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
			path, anchor, ok := strings.Cut(m[1], "#")
			switch {
			case !strings.HasSuffix(path, "load/report.md"):
			case !ok:
				problems = append(problems, Problem{i + 1, l, "a link to the report names no scenario"})
			case !slices.Contains(anchors, anchor):
				problems = append(problems, Problem{i + 1, l, "the report has no heading " + anchor})
			}
		}
		for _, part := range claims(t) {
			if figure(bare(part)) && !cites(part) {
				problems = append(problems, Problem{i + 1, strings.TrimSpace(part), "a figure with no source"})
			}
		}
	}
	for _, s := range Sections {
		if !seen[s] {
			problems = append(problems, Problem{0, "## " + s, "missing section"})
		}
	}
	return problems
}

// claims splits a line into the parts that must each cite their own
// figures: a table row's cells, and a paragraph's or list item's
// sentences and clauses, which end at a period, semicolon or colon and
// the footnote references right after it, followed by a space, so a
// decimal point ends nothing.
func claims(l string) []string {
	if strings.HasPrefix(l, "|") {
		return strings.Split(strings.Trim(l, "|"), "|")
	}
	var out []string
	start := 0
	for i := 0; i < len(l); i++ {
		if !strings.ContainsRune(".;:", rune(l[i])) {
			continue
		}
		end := i + 1
		for {
			loc := footnoteRef.FindStringIndex(l[end:])
			if loc == nil || loc[0] != 0 {
				break
			}
			end += loc[1]
		}
		if end < len(l) && l[end] == ' ' {
			out = append(out, l[start:end])
			start, i = end, end
		}
	}
	return append(out, l[start:])
}

// figure reports whether s states a figure: a digit, or a number spelled
// out.
func figure(s string) bool {
	if digit.MatchString(s) {
		return true
	}
	for _, w := range strings.FieldsFunc(strings.ToLower(s), func(r rune) bool { return !unicode.IsLetter(r) }) {
		if slices.Contains(numberWords, w) {
			return true
		}
	}
	return false
}

// numberWords are the spelled-out numbers figure finds. "One" is left
// out: it is as often a pronoun.
var numberWords = []string{
	"two", "three", "four", "five", "six", "seven", "eight", "nine", "ten", "eleven", "twelve", "twenty",
	"hundred", "thousand", "million", "billion", "half", "halves", "third", "thirds", "quarter",
	"twice", "double", "triple", "twofold", "threefold", "fivefold", "tenfold", "hundredfold",
}

// names are names with a digit in them, which state no figure.
var names = regexp.MustCompile(`\b(S3|EC2|ES256|P-256|p\d\d|R\d+|ADR \d{4}|RFC \d+)\b`)

// bare is l without its code spans, link targets, footnote references
// and names, the parts a digit in which states no figure.
func bare(l string) string {
	l = names.ReplaceAllString(l, "")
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
		path, anchor, _ := strings.Cut(m[1], "#")
		if strings.HasSuffix(path, "load/report.md") && anchor == "" {
			// The report link must name the scenario the figure is from.
			continue
		}
		if path != "" && !strings.Contains(path, "://") {
			return true
		}
	}
	for _, c := range codeSpan.FindAllString(l, -1) {
		if formula.MatchString(c) {
			return true
		}
	}
	return false
}

// formula is an equation: an "=" that isn't part of "<=", ">=", "!=" or
// "==".
var formula = regexp.MustCompile(`(^|[^<>!=])=($|[^=])`)

// Anchors are the anchors of markdown's headings, as GitHub makes them:
// lower case, punctuation dropped, spaces as hyphens, and a repeated
// heading's anchor suffixed -1, -2 and so on.
func Anchors(markdown string) []string {
	var out []string
	count := map[string]int{}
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
		a := b.String()
		if n := count[a]; n > 0 {
			out = append(out, fmt.Sprintf("%s-%d", a, n))
		} else {
			out = append(out, a)
		}
		count[a]++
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
