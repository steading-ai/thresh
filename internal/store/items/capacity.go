package items

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/steading-ai/thresh/internal/domain/capacity"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/store"
)

// scope is k's `<scope>` in a counter's key: `GLOBAL`, `QUEUE#<queueID>`
// or `PIPELINE#<pipelineID>` (docs/data-model.md, "Keys").
func scope(k capacity.Key) string {
	switch k.Scope {
	case capacity.ScopeQueue:
		return "QUEUE#" + k.ID
	case capacity.ScopePipeline:
		return "PIPELINE#" + k.ID
	default:
		return "GLOBAL"
	}
}

// parseScope reads a counter's `<scope>` back.
func parseScope(s string) (capacity.Key, bool) {
	switch {
	case s == "GLOBAL":
		return capacity.Key{Scope: capacity.ScopeGlobal}, true
	case strings.HasPrefix(s, "QUEUE#"):
		return capacity.Key{Scope: capacity.ScopeQueue, ID: strings.TrimPrefix(s, "QUEUE#")}, true
	case strings.HasPrefix(s, "PIPELINE#"):
		return capacity.Key{Scope: capacity.ScopePipeline, ID: strings.TrimPrefix(s, "PIPELINE#")}, true
	}
	return capacity.Key{}, false
}

// CapacityKey is the key of k's environment counter.
func CapacityKey(k capacity.Key) store.Key {
	return store.Key{PK: "CAPACITY#" + scope(k), SK: "COUNTER"}
}

// ExecutingKey is the key of k's executing-jobs counter, which a queue
// and a pipeline have.
func ExecutingKey(k capacity.Key) store.Key {
	return store.Key{PK: "EXECUTING#" + scope(k), SK: "COUNTER"}
}

func holdsOf(keys []capacity.Key) []string {
	out := make([]string, len(keys))
	for i, k := range keys {
		out[i] = scope(k)
	}
	return out
}

// heldBy is the counters an environment item's holds name. A scope it
// doesn't recognise is left out, and capacity.Audit reports the counter
// it misses.
func heldBy(holds []string) []capacity.Key {
	out := make([]capacity.Key, 0, len(holds))
	for _, h := range holds {
		if k, ok := parseScope(h); ok {
			out = append(out, k)
		}
	}
	return out
}

// executing reports a job state counted by the executing counters: from
// acquired until terminal (docs/adr/0005-capacity-and-scheduling.md,
// "Accounting").
func executing(s state.JobState) bool {
	switch s {
	case state.JobAcquired, state.JobRunning, state.JobCanceling, state.JobTimingOut:
		return true
	}
	return false
}

// executingScopes are the executing counters a job in queueID and
// pipelineID counts in.
func executingScopes(queueID, pipelineID string) []capacity.Key {
	var out []capacity.Key
	for _, k := range capacity.Holds(queueID, pipelineID) {
		if k.Scope != capacity.ScopeGlobal {
			out = append(out, k)
		}
	}
	return out
}

// Capacity reads the capacity counters, and recounts them from the
// environments and jobs, for capacity.Audit. Both read the whole table,
// so they suit tests, the load suite and the reconciler's own cadence,
// not a request path.
type Capacity struct {
	Table *store.Table
}

var _ capacity.AuditStore = Capacity{}

// Stored implements capacity.AuditStore.
func (c Capacity) Stored(ctx context.Context) (capacity.Snapshot, error) {
	snap := capacity.Snapshot{Environments: map[capacity.Key]int{}, Executing: map[capacity.Key]int{}}
	err := c.Table.Scan(ctx, expression.Name("sk").Equal(expression.Value("COUNTER")), func(page []store.Item) error {
		for _, it := range page {
			k, err := store.KeyOf(it)
			if err != nil {
				return err
			}
			n, err := number(it[inUse])
			if err != nil {
				return fmt.Errorf("%s: %w", k, err)
			}
			if s, ok := strings.CutPrefix(k.PK, "CAPACITY#"); ok {
				if key, ok := parseScope(s); ok {
					snap.Environments[key] = n
				}
			} else if s, ok := strings.CutPrefix(k.PK, "EXECUTING#"); ok {
				if key, ok := parseScope(s); ok {
					snap.Executing[key] = n
				}
			}
		}
		return nil
	})
	return nonzero(snap), err
}

// Recount implements capacity.AuditStore: every environment that hasn't
// ended counts at the counters it holds, and every job from acquired
// until terminal at its queue's and pipeline's executing counters.
func (c Capacity) Recount(ctx context.Context) (capacity.Snapshot, error) {
	snap := capacity.Snapshot{Environments: map[capacity.Key]int{}, Executing: map[capacity.Key]int{}}
	cond := expression.Name("sk").Equal(expression.Value("ENV")).Or(expression.Name("sk").Equal(expression.Value("JOB")))
	err := c.Table.Scan(ctx, cond, func(page []store.Item) error {
		for _, it := range page {
			k, err := store.KeyOf(it)
			if err != nil {
				return err
			}
			switch k.SK {
			case "ENV":
				e, err := Decode[Environment](it)
				if err != nil {
					return err
				}
				if state.Env.Terminal(e.State) {
					continue
				}
				for _, h := range heldBy(e.Holds) {
					snap.Environments[h]++
				}
			case "JOB":
				j, err := Decode[Job](it)
				if err != nil {
					return err
				}
				if !executing(j.State) {
					continue
				}
				for _, h := range executingScopes(j.QueueID, j.PipelineID) {
					snap.Executing[h]++
				}
			}
		}
		return nil
	})
	return nonzero(snap), err
}

// Snapshot is the stored counts, as capacity.Snapshot names them.
func (c Capacity) Snapshot(ctx context.Context) (capacity.Snapshot, error) { return c.Stored(ctx) }

func nonzero(s capacity.Snapshot) capacity.Snapshot {
	for _, m := range []map[capacity.Key]int{s.Environments, s.Executing} {
		for k, n := range m {
			if n == 0 {
				delete(m, k)
			}
		}
	}
	return s
}

func number(v types.AttributeValue) (int, error) {
	n, ok := v.(*types.AttributeValueMemberN)
	if !ok {
		return 0, nil
	}
	return strconv.Atoi(n.Value)
}
