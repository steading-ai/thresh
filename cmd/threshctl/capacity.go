package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"maps"
	"slices"
	"time"

	"github.com/steading-ai/thresh/internal/domain/capacity"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/store/items"
)

// counts is what threshctl capacity prints: each counter's stored count,
// named as capacity.Key names it, and each pipeline's fair share of a
// queue, named "<queue>/<pipeline>". With -audit it adds every counter and
// share whose stored count differs from its environments' and jobs'
// recount, of those no write moved during the audit (capacity.Audit). A
// share's drift is listed apart, since a share is counted for fairness
// and never limits.
type counts struct {
	Environments map[string]int   `json:"environments"`
	Executing    map[string]int   `json:"executing"`
	Shares       map[string]share `json:"shares"`
	Drift        []string         `json:"drift,omitempty"`
	ShareDrift   []string         `json:"share_drift,omitempty"`
}

// share is a pipeline's fair share of a queue: its environments there
// that haven't ended, and its runnable jobs there.
type share struct {
	Environments int `json:"environments"`
	Runnable     int `json:"runnable"`
}

// runCapacity prints the capacity counters and fair shares as one JSON
// object and, with -audit, fails with status 1 when any has drifted
// (capacity.Audit).
func runCapacity(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("capacity", flag.ContinueOnError)
	fs.SetOutput(stderr)
	table := fs.String("table", defs.Thresh.Name, "the table to read")
	audit := fs.Bool("audit", false, "recount every counter and report drift")
	watch := fs.Duration("watch", 0, "print every counter with its limit, one JSON line per sample, at this interval until stopped")
	if err := fs.Parse(args); err != nil || fs.NArg() != 0 || (*watch > 0 && *audit) {
		_, _ = fmt.Fprintln(stderr, errUsage)
		return 2
	}
	t, err := openTable(ctx, *table)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, "threshctl capacity:", err)
		return 1
	}
	c := items.Capacity{Table: t}
	if *watch > 0 {
		if err := watchCounters(ctx, c, *watch, stdout); err != nil && ctx.Err() == nil {
			_, _ = fmt.Fprintln(stderr, "threshctl capacity:", err)
			return 1
		}
		return 0
	}
	snap, err := c.Stored(ctx)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, "threshctl capacity:", err)
		return 1
	}
	out := counts{Environments: named(snap.Environments), Executing: named(snap.Executing), Shares: shares(snap)}
	if *audit {
		drift, err := capacity.Audit(ctx, c)
		if err != nil {
			_, _ = fmt.Fprintln(stderr, "threshctl capacity:", err)
			return 1
		}
		for _, d := range drift {
			if d.Key.Scope == capacity.ScopeShare {
				out.ShareDrift = append(out.ShareDrift, d.String())
			} else {
				out.Drift = append(out.Drift, d.String())
			}
		}
	}
	if err := json.NewEncoder(stdout).Encode(out); err != nil {
		_, _ = fmt.Fprintln(stderr, "threshctl capacity:", err)
		return 1
	}
	if len(out.Drift) > 0 {
		_, _ = fmt.Fprintf(stderr, "threshctl capacity: %d counters drifted: %v\n", len(out.Drift), out.Drift)
	}
	if len(out.ShareDrift) > 0 {
		_, _ = fmt.Fprintf(stderr, "threshctl capacity: %d fair shares drifted: %v\n", len(out.ShareDrift), out.ShareDrift)
	}
	if len(out.Drift) > 0 || len(out.ShareDrift) > 0 {
		return 1
	}
	return 0
}

// shares are snap's fair shares, each named by its key's ID,
// "<queue>/<pipeline>".
func shares(snap capacity.Snapshot) map[string]share {
	out := map[string]share{}
	for k, n := range snap.ShareEnvironments {
		s := out[k.ID]
		s.Environments = n
		out[k.ID] = s
	}
	for k, n := range snap.ShareRunnable {
		s := out[k.ID]
		s.Runnable = n
		out[k.ID] = s
	}
	return out
}

// sample is one line threshctl capacity -watch prints.
type sample struct {
	At       time.Time `json:"at"`
	Counters []counter `json:"counters"`
}

// counter is one counter in a sample, named as capacity.Key names it.
type counter struct {
	Name      string `json:"name"`
	Executing bool   `json:"executing,omitempty"`
	InUse     int    `json:"in_use"`
	Limit     int    `json:"limit,omitempty"`
}

// rediscover is how often watchCounters scans for counters it hasn't seen.
const rediscover = 10 * time.Second

// watchCounters prints a sample of every counter each interval until ctx
// ends. It finds the counters by scanning the table, at first and then
// each rediscover, and reads them by key in between, so a sample reads a
// few items however many the table holds. Configuring a limit writes its
// counter, so a watch started after the configuration samples every
// limited counter from the first; a counter configured later is sampled
// from the next scan.
func watchCounters(ctx context.Context, c items.Capacity, interval time.Duration, w io.Writer) error {
	envs, executing := map[capacity.Key]bool{}, map[capacity.Key]bool{}
	enc := json.NewEncoder(w)
	tick := time.NewTicker(interval)
	defer tick.Stop()
	var scanned time.Time
	for {
		if time.Since(scanned) >= rediscover {
			snap, err := c.Stored(ctx)
			if err != nil {
				return err
			}
			for k := range snap.Environments {
				envs[k] = true
			}
			for k := range snap.Executing {
				executing[k] = true
			}
			envs[capacity.Key{Scope: capacity.ScopeGlobal}] = true
			scanned = time.Now()
		}
		cs, err := c.Counters(ctx, slices.Collect(maps.Keys(envs)), slices.Collect(maps.Keys(executing)))
		if err != nil {
			return err
		}
		s := sample{At: time.Now().UTC(), Counters: make([]counter, len(cs))}
		for i, k := range cs {
			s.Counters[i] = counter{Name: k.Key.String(), Executing: k.Executing, InUse: k.InUse, Limit: k.Limit}
		}
		if err := enc.Encode(s); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
	}
}

// named keys counts by their capacity.Key's String.
func named(m map[capacity.Key]int) map[string]int {
	out := make(map[string]int, len(m))
	for k, n := range m {
		out[k.String()] = n
	}
	return out
}
