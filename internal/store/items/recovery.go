package items

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/steading-ai/thresh/internal/domain/recovery"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/store"
)

// Sweeps implements recovery.Sweeps over the due index.
type Sweeps struct {
	Table *store.Table
}

var _ recovery.Sweeps = Sweeps{}

// guardedKeys are the key prefixes of the items deadlines guard.
var guardedKeys = map[state.Entity]func(string) store.Key{
	state.EntityJob:         JobKey,
	state.EntityEnvironment: EnvironmentKey,
	state.EntityBuild:       BuildKey,
}

// guardedOf is the entity and ID of the item key names, which a deadline
// guards.
func guardedOf(key store.Key) (state.Entity, string, bool) {
	for e, k := range guardedKeys {
		if id, ok := strings.CutPrefix(key.PK, k("").PK); ok && k(id) == key {
			return e, id, true
		}
	}
	return "", "", false
}

// Overdue implements recovery.Sweeps: up to limit items from each due
// partition, merged by next_due. An item's due deadlines come from the
// index's copy of it, which may lag; the consequence a due deadline fires
// reads the epoch again strongly, so a lagging copy fires nothing stale.
// An item no deadline guards, or whose deadlines don't parse, is left out
// and reported with the rest.
func (s Sweeps) Overdue(ctx context.Context, before time.Time, limit int) ([]recovery.Guarded, error) {
	type listed struct {
		next string
		g    recovery.Guarded
	}
	var all []listed
	var errs []error
	bound := store.Due(before)
	for shard := range store.DueShards {
		its, err := s.Table.IndexBefore(ctx, "due", store.DuePK, fmt.Sprintf("DUE#%d", shard), store.NextDue, bound, int32(limit))
		if err != nil {
			return nil, err
		}
		for _, it := range its {
			key, err := store.KeyOf(it)
			if err != nil {
				return nil, err
			}
			entity, id, ok := guardedOf(key)
			if !ok {
				errs = append(errs, fmt.Errorf("items: %s is in the due index but no deadline guards it", key))
				continue
			}
			due, err := dues(it, entity, id)
			if err != nil {
				errs = append(errs, err)
				continue
			}
			next, ok := it[store.NextDue].(*types.AttributeValueMemberS)
			if !ok {
				errs = append(errs, fmt.Errorf("items: %s is in the due index with no %s string", key, store.NextDue))
				continue
			}
			all = append(all, listed{next.Value, recovery.Guarded{Entity: entity, ID: id, Due: due}})
		}
	}
	sort.SliceStable(all, func(i, j int) bool { return all[i].next < all[j].next })
	all = all[:min(limit, len(all))]
	out := make([]recovery.Guarded, 0, len(all))
	for _, l := range all {
		out = append(out, l.g)
	}
	return out, errors.Join(errs...)
}

// Settle implements recovery.Sweeps. It reads the item strongly, and
// writes on condition that every due time and next_due are still as it
// read them; a write that changed one meanwhile kept next_due itself, so
// Settle leaves it then, as it does an item that is gone.
func (s Sweeps) Settle(ctx context.Context, entity state.Entity, id string, keep func(recovery.Due) bool) error {
	keyOf, ok := guardedKeys[entity]
	if !ok {
		return fmt.Errorf("items: no deadline guards a %s", entity)
	}
	key := keyOf(id)
	it, err := s.Table.Get(ctx, key, true)
	if errors.Is(err, store.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	due, err := dues(it, entity, id)
	if err != nil {
		return err
	}
	var next string
	for _, d := range due {
		if at := store.Due(d.At); keep(d) && (next == "" || at < next) {
			next = at
		}
	}
	cond := unchanged(it, store.NextDue)
	for _, k := range state.TimerKinds() {
		if k.Entity() == entity {
			cond = cond.And(unchanged(it, k.DueAttribute()))
		}
	}
	u := store.ClearNextDue(expression.UpdateBuilder{})
	if next != "" {
		u = store.SetNextDue(expression.UpdateBuilder{}, next)
	}
	_, err = s.Table.Update(ctx, key, u, cond)
	var condErr *store.ConditionError
	if errors.As(err, &condErr) || errors.Is(err, store.ErrNotFound) {
		return nil
	}
	return err
}

// unchanged is the condition that the string attribute name is still as
// it is in it, or still absent.
func unchanged(it store.Item, name string) expression.ConditionBuilder {
	n := expression.NameNoDotSplit(name)
	if v, ok := it[name].(*types.AttributeValueMemberS); ok {
		return n.Equal(expression.Value(v.Value))
	}
	return expression.AttributeNotExists(n)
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
