package items

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"strconv"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/store"
)

// ActivityShards is how many counter shards count the non-terminal builds
// and environments (docs/adr/0003-events-and-deadlines.md, "Reconciler").
const ActivityShards = defs.ActivityShards

// activityCount is a shard's count attribute, count, which is a DynamoDB
// reserved word, so every expression names it through
// ExpressionAttributeNames.
const activityCount = "count"

// ActivityPartition is the partition key of shard n.
func ActivityPartition(n int) string { return "ACTIVITY#" + strconv.Itoa(n) }

// ActivityKey is the key of the shard that counts the build or
// environment id: the one its ID hashes to, so its creation and its end
// count in the same shard.
func ActivityKey(id string) store.Key {
	h := fnv.New32a()
	_, _ = h.Write([]byte(id))
	return store.Key{PK: ActivityPartition(int(h.Sum32() % ActivityShards)), SK: "COUNTER"}
}

// countActivity adds to tx the change of id's shard by delta: +1 when a
// build or environment begins, or a build is reopened, and -1 when it
// ends, which the shard must still count, so a corrupted shard refuses
// the transaction rather than going negative (docs/data-model.md,
// "Release transaction").
func countActivity(tx *store.Tx, id string, delta int) {
	var cond expression.ConditionBuilder
	if delta < 0 {
		cond = expression.Name(activityCount).GreaterThanEqual(expression.Value(-delta))
	}
	tx.Update(ActivityKey(id), expression.Add(expression.Name(activityCount), expression.Value(delta)), cond)
}

// Activity sums every shard with a strongly consistent read: the number of
// builds and environments that haven't ended. A shard never written
// counts nothing.
func Activity(ctx context.Context, t *store.Table) (int, error) {
	keys := make([]store.Key, ActivityShards)
	for n := range keys {
		keys[n] = store.Key{PK: ActivityPartition(n), SK: "COUNTER"}
	}
	its, err := t.GetMany(ctx, keys, true)
	if err != nil {
		return 0, err
	}
	sum := 0
	for _, it := range its {
		v, ok := it[activityCount].(*types.AttributeValueMemberN)
		if !ok {
			continue
		}
		n, err := strconv.Atoi(v.Value)
		if err != nil {
			return 0, fmt.Errorf("items: activity shard %v: count %q: %w", it["pk"], v.Value, err)
		}
		sum += n
	}
	return sum, nil
}

// writeRetrying sends tx, up to attempts times while DynamoDB cancels it
// for a reason a retry may get past, such as a conflict on a shard
// another transaction writes, calling wait between sends with the number
// of the retry, from 1.
func writeRetrying(ctx context.Context, t *store.Table, tx *store.Tx, attempts int, wait func(context.Context, int) error) error {
	var err error
	for attempt := range attempts {
		if attempt > 0 {
			if werr := wait(ctx, attempt); werr != nil {
				return errors.Join(err, werr)
			}
		}
		err = t.Write(ctx, tx)
		var txErr *store.TxError
		if !errors.As(err, &txErr) || !txErr.Retryable() {
			return err
		}
	}
	return err
}
