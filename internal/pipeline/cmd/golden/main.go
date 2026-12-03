// Command golden writes the golden model of every pipeline fixture in
// internal/pipeline/testdata beside it, as <name>.golden.json, and the
// golden jobs of every fixture in its matrix directory likewise. With
// -check it writes nothing and exits 1 if a golden file is missing or
// stale.
//
//	go run ./internal/pipeline/cmd/golden [-check] [-dir internal/pipeline/testdata]
package main

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/steading-ai/thresh/internal/pipeline"
)

func main() {
	check := flag.Bool("check", false, "exit 1 if a golden file is missing or stale, writing nothing")
	dir := flag.String("dir", "internal/pipeline/testdata", "the fixture directory")
	flag.Parse()

	var problems []error
	for _, set := range []struct {
		dir    string
		golden func([]byte) ([]byte, error)
	}{
		{*dir, pipeline.Golden},
		{filepath.Join(*dir, "matrix"), pipeline.ExpandGolden},
	} {
		fixtures, err := filepath.Glob(filepath.Join(set.dir, "*.yaml"))
		if err != nil {
			fail(err)
		}
		if len(fixtures) == 0 {
			fail(fmt.Errorf("%s holds no fixtures", set.dir))
		}
		for _, fixture := range fixtures {
			if err := golden(fixture, set.golden, *check); err != nil {
				problems = append(problems, err)
			}
		}
	}
	if len(problems) > 0 {
		fail(errors.Join(problems...))
	}
}

func golden(fixture string, render func([]byte) ([]byte, error), check bool) error {
	src, err := os.ReadFile(fixture)
	if err != nil {
		return err
	}
	want, err := render(src)
	if err != nil {
		return fmt.Errorf("%s: %w", fixture, err)
	}
	file := strings.TrimSuffix(fixture, ".yaml") + ".golden.json"
	got, err := os.ReadFile(file)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if bytes.Equal(got, want) {
		return nil
	}
	if check {
		return fmt.Errorf("%s is stale: run go run ./internal/pipeline/cmd/golden", file)
	}
	return os.WriteFile(file, want, 0o644)
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "golden:", err)
	os.Exit(1)
}
