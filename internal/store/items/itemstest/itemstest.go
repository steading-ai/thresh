// Package itemstest holds helpers for specs that write the table's items
// directly rather than through the transactions that create them.
package itemstest

import (
	"context"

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
