package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"

	"github.com/steading-ai/thresh/internal/domain/capacity"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/store/items"
)

// counts is what threshctl capacity prints: each counter's stored count,
// named as capacity.Key names it, and with -audit every counter whose
// stored count differs from its environments' and jobs' recount.
type counts struct {
	Environments map[string]int `json:"environments"`
	Executing    map[string]int `json:"executing"`
	Drift        []string       `json:"drift,omitempty"`
}

// runCapacity prints the capacity counters as one JSON object and, with
// -audit, fails with status 1 when any has drifted (capacity.Audit).
func runCapacity(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("capacity", flag.ContinueOnError)
	fs.SetOutput(stderr)
	table := fs.String("table", defs.Thresh.Name, "the table to read")
	audit := fs.Bool("audit", false, "recount every counter and report drift")
	if err := fs.Parse(args); err != nil || fs.NArg() != 0 {
		_, _ = fmt.Fprintln(stderr, errUsage)
		return 2
	}
	t, err := openTable(ctx, *table)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, "threshctl capacity:", err)
		return 1
	}
	c := items.Capacity{Table: t}
	snap, err := c.Stored(ctx)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, "threshctl capacity:", err)
		return 1
	}
	out := counts{Environments: named(snap.Environments), Executing: named(snap.Executing)}
	if *audit {
		drift, err := capacity.Audit(ctx, c)
		if err != nil {
			_, _ = fmt.Fprintln(stderr, "threshctl capacity:", err)
			return 1
		}
		for _, d := range drift {
			out.Drift = append(out.Drift, d.String())
		}
	}
	if err := json.NewEncoder(stdout).Encode(out); err != nil {
		_, _ = fmt.Fprintln(stderr, "threshctl capacity:", err)
		return 1
	}
	if len(out.Drift) > 0 {
		_, _ = fmt.Fprintf(stderr, "threshctl capacity: %d counters drifted: %v\n", len(out.Drift), out.Drift)
		return 1
	}
	return 0
}

// named keys counts by their capacity.Key's String.
func named(m map[capacity.Key]int) map[string]int {
	out := make(map[string]int, len(m))
	for k, n := range m {
		out[k.String()] = n
	}
	return out
}
