package capacity

import "context"

// Usage is how many environments one counter holds against its limit,
// and how many runnable jobs wait for an environment under it.
type Usage struct {
	Key   Key
	InUse int
	// Limit is the counter's limit; zero for none.
	Limit int
	// Waiting counts the runnable jobs the counter's scope covers, which
	// the fair-share items count per queue and pipeline.
	Waiting int
}

// UsageStore reads counters and fair-share items: items.Scheduling.
type UsageStore interface {
	// Counter returns the environments k holds and its limit, zero for
	// none; a counter never written reads as zeros.
	Counter(ctx context.Context, k Key) (inUse, limit int, err error)
	// Waiting returns queue's runnable jobs, by pipeline ID.
	Waiting(ctx context.Context, queue string) (map[string]int, error)
}

// UsageOf reads k's usage. queues are the queues whose runnable jobs k
// covers: every queue for the global counter, the queue itself for a
// queue's, and its cluster's queues for a pipeline's, whose jobs it counts
// in each.
func UsageOf(ctx context.Context, s UsageStore, k Key, queues []string) (Usage, error) {
	u := Usage{Key: k}
	var err error
	if u.InUse, u.Limit, err = s.Counter(ctx, k); err != nil {
		return Usage{}, err
	}
	for _, q := range queues {
		w, err := s.Waiting(ctx, q)
		if err != nil {
			return Usage{}, err
		}
		for pipeline, n := range w {
			if k.Scope != ScopePipeline || pipeline == k.ID {
				u.Waiting += n
			}
		}
	}
	return u, nil
}
