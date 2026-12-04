package items

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/steading-ai/thresh/internal/domain/recovery"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/store"
)

// Sweeps implements recovery.Sweeps over the live_envs index.
type Sweeps struct {
	Table *store.Table
}

var _ recovery.Sweeps = Sweeps{}

// Stalest implements recovery.Sweeps: up to limit environments from each
// live_envs partition, merged by reconciled_at. An environment's due
// deadlines come from the index's copy of it, which may lag, and its
// job's from a strong read; the consequence a due deadline fires reads the
// epoch again strongly, so a lagging copy fires nothing stale.
func (s Sweeps) Stalest(ctx context.Context, limit int) ([]recovery.Live, error) {
	type live struct {
		env Environment
		it  store.Item
	}
	var all []live
	for shard := range LiveShards {
		its, err := s.Table.Index(ctx, "live_envs", "live_pk", fmt.Sprintf("LIVE#%d", shard), int32(limit))
		if err != nil {
			return nil, err
		}
		for _, it := range its {
			env, err := Decode[Environment](it)
			if err != nil {
				return nil, err
			}
			all = append(all, live{env, it})
		}
	}
	sort.SliceStable(all, func(i, j int) bool { return all[i].env.ReconciledAt < all[j].env.ReconciledAt })
	all = all[:min(limit, len(all))]
	out := make([]recovery.Live, 0, len(all))
	for _, l := range all {
		due, err := dues(l.it, state.EntityEnvironment, l.env.ID)
		if err != nil {
			return nil, err
		}
		if l.env.JobID != "" {
			it, err := s.Table.Get(ctx, JobKey(l.env.JobID), true)
			switch {
			case errors.Is(err, store.ErrNotFound):
			case err != nil:
				return nil, err
			default:
				jd, err := dues(it, state.EntityJob, l.env.JobID)
				if err != nil {
					return nil, err
				}
				due = append(due, jd...)
			}
		}
		out = append(out, recovery.Live{EnvID: l.env.ID, Due: due})
	}
	return out, nil
}

// Reconciled implements recovery.Sweeps. An environment that has ended
// meanwhile, and so left the index, is left as it is.
func (s Sweeps) Reconciled(ctx context.Context, envID string, at time.Time) error {
	_, err := s.Table.Update(ctx, EnvironmentKey(envID),
		expression.Set(expression.Name("reconciled_at"), expression.Value(Time(at))),
		expression.AttributeExists(expression.Name("live_pk")))
	var cond *store.ConditionError
	if errors.As(err, &cond) || errors.Is(err, store.ErrNotFound) {
		return nil
	}
	return err
}

// dues lists the deadlines of entity's kinds still due on it, the item
// of id.
func dues(it store.Item, entity state.Entity, id string) ([]recovery.Due, error) {
	var out []recovery.Due
	for _, k := range state.TimerKinds() {
		if k.Entity() != entity {
			continue
		}
		at, ok := it[k.DueAttribute()].(*types.AttributeValueMemberS)
		if !ok {
			continue
		}
		due, err := time.Parse(state.DueLayout, at.Value)
		if err != nil {
			return nil, fmt.Errorf("%s of %s: %w", k.DueAttribute(), id, err)
		}
		var epoch int64
		if n, ok := it[k.EpochAttribute()].(*types.AttributeValueMemberN); ok {
			if epoch, err = strconv.ParseInt(n.Value, 10, 64); err != nil {
				return nil, fmt.Errorf("%s of %s: %w", k.EpochAttribute(), id, err)
			}
		}
		out = append(out, recovery.Due{Kind: k, Entity: id, Epoch: epoch, At: due})
	}
	return out, nil
}
