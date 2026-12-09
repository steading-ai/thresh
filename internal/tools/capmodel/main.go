// Command capmodel computes docs/capacity.md's workload model, headroom
// and running cost from the Saturation scenario of docs/load/report.md,
// and writes them between the document's capmodel markers. With -check it
// writes nothing, and exits 1 if the document differs.
//
//	go run ./internal/tools/capmodel
package main

import (
	"flag"
	"fmt"
	"os"
	"slices"
	"strings"
)

// scenario is the report's scenario the model reads: jobs that run and
// end at a steady rate against a full limit.
const scenario = "Saturation"

// Update replaces each generated block of doc with blocks' text, and fails
// on a block whose markers are missing.
func Update(doc string, blocks map[string]string) (string, error) {
	names := make([]string, 0, len(blocks))
	for name := range blocks {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		begin, end := "<!-- capmodel:"+name+" -->\n", "<!-- end of capmodel:"+name+" -->"
		i, j := strings.Index(doc, begin), strings.Index(doc, end)
		if i < 0 || j < i {
			return "", fmt.Errorf("docs/capacity.md has no %q and %q around the %s block", strings.TrimSpace(begin), end, name)
		}
		doc = doc[:i+len(begin)] + "\n" + blocks[name] + "\n" + doc[j:]
	}
	return doc, nil
}

// Generate is doc with its blocks computed from report.
func Generate(doc, report string) (string, error) {
	sc, err := Parse(report, scenario)
	if err != nil {
		return "", err
	}
	m, err := Build(sc)
	if err != nil {
		return "", err
	}
	return Update(doc, m.Blocks())
}

func main() {
	check := flag.Bool("check", false, "exit 1 if docs/capacity.md differs, writing nothing")
	flag.Parse()
	doc, err := os.ReadFile("docs/capacity.md")
	if err != nil {
		fail(err)
	}
	report, err := os.ReadFile("docs/load/report.md")
	if err != nil {
		fail(err)
	}
	out, err := Generate(string(doc), string(report))
	if err != nil {
		fail(err)
	}
	if *check {
		if out != string(doc) {
			fmt.Fprintln(os.Stderr, "docs/capacity.md differs from the model of docs/load/report.md: run go run ./internal/tools/capmodel")
			os.Exit(1)
		}
		return
	}
	if err := os.WriteFile("docs/capacity.md", []byte(out), 0o644); err != nil {
		fail(err)
	}
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "capmodel:", err)
	os.Exit(2)
}
