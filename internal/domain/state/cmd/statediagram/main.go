// Command statediagram writes the state machines in internal/domain/state
// into docs/state-machines.md as Mermaid diagrams and transition tables.
// With -check it writes nothing and exits 1 if the document is stale.
//
//	go run ./internal/domain/state/cmd/statediagram [-check] [-file docs/state-machines.md]
package main

import (
	"bytes"
	"flag"
	"fmt"
	"os"

	"github.com/steading-ai/thresh/internal/domain/state"
)

func main() {
	check := flag.Bool("check", false, "exit 1 if the document doesn't match the tables, writing nothing")
	file := flag.String("file", "docs/state-machines.md", "the document to update")
	flag.Parse()

	doc, err := os.ReadFile(*file)
	if err != nil {
		fail(err)
	}
	want, err := state.Document(doc)
	if err != nil {
		fail(fmt.Errorf("%s: %w", *file, err))
	}
	if *check {
		if !bytes.Equal(doc, want) {
			fail(fmt.Errorf("%s is stale: run go run ./internal/domain/state/cmd/statediagram", *file))
		}
		return
	}
	if !bytes.Equal(doc, want) {
		if err := os.WriteFile(*file, want, 0o644); err != nil {
			fail(err)
		}
	}
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "statediagram:", err)
	os.Exit(1)
}
