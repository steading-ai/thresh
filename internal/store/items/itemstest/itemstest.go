// Package itemstest holds helpers for specs that write the table's items
// directly rather than through the transactions that create them.
package itemstest

import (
	"context"
	"errors"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"

	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
)

// CountActivity counts each build or environment ids names in its activity
// shard, as the transaction that creates it does, so the transaction that
// ends it finds it counted (docs/data-model.md, "activity shard").
func CountActivity(ctx context.Context, t *store.Table, ids ...string) error {
	for _, id := range ids {
		var tx store.Tx
		tx.Update(items.ActivityKey(id), expression.Add(expression.Name("count"), expression.Value(1)), expression.ConditionBuilder{})
		if err := t.Write(ctx, &tx); err != nil {
			return err
		}
	}
	return nil
}

// Activity is the count of the activity shard that counts the build or
// environment id, which other builds and environments may share.
func Activity(ctx context.Context, t *store.Table, id string) (int, error) {
	it, err := t.Get(ctx, items.ActivityKey(id), true)
	if errors.Is(err, store.ErrNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	c, err := items.Decode[struct {
		Count int `dynamodbav:"count"`
	}](it)
	return c.Count, err
}
