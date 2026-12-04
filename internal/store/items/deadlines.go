package items

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/store"
)

// Deadlines reads the deadline epochs the timers' Dispatcher checks a
// fired deadline against.
type Deadlines struct {
	Table *store.Table
}

// Epoch returns a reader of kind's epoch on the item of the entity it
// guards, with a strongly consistent read. An item that doesn't exist,
// has never armed kind, or holds no due time for it, because its deadline
// has ended, is at epoch 0, which no armed deadline carries, so a timer
// still firing for it is dropped.
func (d Deadlines) Epoch(kind state.TimerKind) func(ctx context.Context, id string) (int64, error) {
	key := map[state.Entity]func(string) store.Key{
		state.EntityBuild: BuildKey, state.EntityJob: JobKey, state.EntityEnvironment: EnvironmentKey,
	}[kind.Entity()]
	return func(ctx context.Context, id string) (int64, error) {
		it, err := d.Table.Get(ctx, key(id), true)
		if errors.Is(err, store.ErrNotFound) {
			return 0, nil
		}
		if err != nil {
			return 0, err
		}
		v, ok := it[kind.EpochAttribute()]
		if _, due := it[kind.DueAttribute()]; !ok || !due {
			return 0, nil
		}
		n, ok := v.(*types.AttributeValueMemberN)
		if !ok {
			return 0, fmt.Errorf("%s of %s is not a number", kind.EpochAttribute(), key(id))
		}
		return strconv.ParseInt(n.Value, 10, 64)
	}
}
