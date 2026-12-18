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

// writes is the attribute of a counter or share item that every write
// moving its counts adds one to, in the same update, so an audit can tell
// a counter no write moved between two reads from one that writes moved
// and moved back.
const writes = "writes"

// counted is u, which moves a counter's or share item's counts, adding
// one to its writes.
func counted(u expression.UpdateBuilder) expression.UpdateBuilder {
	return u.Add(expression.Name(writes), expression.Value(1))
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
	snap := newSnapshot()
	cond := expression.Name("sk").Equal(expression.Value("COUNTER")).Or(expression.Name("pk").BeginsWith("SHARE#"))
	err := c.Table.Scan(ctx, cond, func(page []store.Item) error {
		for _, it := range page {
			k, err := store.KeyOf(it)
			if err != nil {
				return err
			}
			if queue, ok := strings.CutPrefix(k.PK, "SHARE#"); ok {
				s, err := Decode[Share](it)
				if err != nil {
					return err
				}
				key := capacity.ShareKey(queue, strings.TrimPrefix(k.SK, sharePrefix))
				snap.ShareEnvironments[key], snap.ShareRunnable[key] = s.Envs, s.Runnable
				snap.ShareWrites[key] = s.Writes
				continue
			}
			n, err := number(it[inUse])
			if err != nil {
				return fmt.Errorf("%s: %w", k, err)
			}
			w, err := number(it[writes])
			if err != nil {
				return fmt.Errorf("%s: %w", k, err)
			}
			if s, ok := strings.CutPrefix(k.PK, "CAPACITY#"); ok {
				if key, ok := parseScope(s); ok {
					snap.Environments[key], snap.EnvironmentWrites[key] = n, w
				}
			} else if s, ok := strings.CutPrefix(k.PK, "EXECUTING#"); ok {
				if key, ok := parseScope(s); ok {
					snap.Executing[key], snap.ExecutingWrites[key] = n, w
				}
			}
		}
		return nil
	})
	return nonzero(snap), err
}

// Recount implements capacity.AuditStore: every environment that hasn't
// ended counts at the counters it holds and at its pipeline's share of
// its queue, every job from acquired until terminal at its queue's and
// pipeline's executing counters, and every runnable job at its pipeline's
// share of its queue. An environment or job with no pipeline has no share.
func (c Capacity) Recount(ctx context.Context) (capacity.Snapshot, error) {
	snap := newSnapshot()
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
				if e.PipelineID != "" {
					snap.ShareEnvironments[capacity.ShareKey(e.QueueID, e.PipelineID)]++
				}
			case "JOB":
				j, err := Decode[Job](it)
				if err != nil {
					return err
				}
				if j.State == state.JobRunnable && j.PipelineID != "" {
					snap.ShareRunnable[capacity.ShareKey(j.QueueID, j.PipelineID)]++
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

func newSnapshot() capacity.Snapshot {
	return capacity.Snapshot{
		Environments: map[capacity.Key]int{}, Executing: map[capacity.Key]int{},
		ShareEnvironments: map[capacity.Key]int{}, ShareRunnable: map[capacity.Key]int{},
		EnvironmentWrites: map[capacity.Key]int{}, ExecutingWrites: map[capacity.Key]int{}, ShareWrites: map[capacity.Key]int{},
	}
}

func nonzero(s capacity.Snapshot) capacity.Snapshot {
	for _, m := range []map[capacity.Key]int{s.Environments, s.Executing, s.ShareEnvironments, s.ShareRunnable} {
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

// Counter is one capacity counter as stored: whose it is, whether it
// counts executing jobs rather than environments, how many it holds, and
// its limit, zero for none.
type Counter struct {
	Key       capacity.Key
	Executing bool
	InUse     int
	Limit     int
}

// Counters reads the environment counters at envs and the executing
// counters at executing, strongly consistent, by key rather than by
// scanning the table. A counter that doesn't exist is left out.
func (c Capacity) Counters(ctx context.Context, envs, executing []capacity.Key) ([]Counter, error) {
	keys := make([]store.Key, 0, len(envs)+len(executing))
	for _, k := range envs {
		keys = append(keys, CapacityKey(k))
	}
	for _, k := range executing {
		keys = append(keys, ExecutingKey(k))
	}
	its, err := c.Table.GetMany(ctx, keys, true)
	if err != nil {
		return nil, err
	}
	out := make([]Counter, 0, len(its))
	for _, it := range its {
		k, err := store.KeyOf(it)
		if err != nil {
			return nil, err
		}
		v, err := Decode[struct {
			InUse int `dynamodbav:"in_use"`
			Limit int `dynamodbav:"limit"`
		}](it)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", k, err)
		}
		s, executing := strings.CutPrefix(k.PK, "EXECUTING#")
		if !executing {
			s = strings.TrimPrefix(k.PK, "CAPACITY#")
		}
		key, ok := parseScope(s)
		if !ok {
			return nil, fmt.Errorf("%s isn't a capacity counter", k)
		}
		out = append(out, Counter{Key: key, Executing: executing, InUse: v.InUse, Limit: v.Limit})
	}
	return out, nil
}
