package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/steading-ai/thresh/internal/domain/state"
)

// VersionAttribute holds every mutable item's version (docs/data-model.md,
// "Versioning").
const VersionAttribute = "version"

// Mutation is what a transition changes, besides the version, and what
// else must hold for it to apply, such as the state it moves from.
type Mutation struct {
	Update    expression.UpdateBuilder
	Condition expression.ConditionBuilder
}

// ErrStale reports a transition computed from a version that is no longer
// the item's.
type ErrStale struct {
	Current state.Version
}

func (e ErrStale) Error() string {
	return fmt.Sprintf("store: stale version: the item is at version %d", e.Current)
}

// ConditionError reports a transition from the item's current version
// whose Mutation.Condition didn't hold. Current is the item as it is.
type ConditionError struct {
	Key     Key
	Current Item
}

func (e *ConditionError) Error() string {
	return fmt.Sprintf("store: transition of %s: its condition doesn't hold", e.Key)
}

// Transition applies mutate's changes to the item at key, and sets its
// version to from's next, only if the item is at version from and
// mutate's condition holds. It returns the item as written. It returns
// ErrStale when the item is at another version, an error wrapping
// ErrNotFound when there is no item, and a *ConditionError when only
// mutate's condition failed. mutate must not change the version itself:
// DynamoDB refuses an update that sets one attribute twice.
func (t *Table) Transition(ctx context.Context, key Key, from state.Version, mutate func(*Mutation)) (Item, error) {
	var m Mutation
	if mutate != nil {
		mutate(&m)
	}
	version := expression.Name(VersionAttribute)
	cond := version.Equal(expression.Value(from))
	if m.Condition.IsSet() {
		cond = cond.And(m.Condition)
	}
	expr, err := expression.NewBuilder().
		WithUpdate(m.Update.Set(version, expression.Value(from.Next()))).
		WithCondition(cond).
		Build()
	if err != nil {
		return nil, fmt.Errorf("store: transition of %s: %w", key, err)
	}
	out, err := t.api.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName:                           &t.name,
		Key:                                 key.attributes(),
		UpdateExpression:                    expr.Update(),
		ConditionExpression:                 expr.Condition(),
		ExpressionAttributeNames:            expr.Names(),
		ExpressionAttributeValues:           expr.Values(),
		ReturnValues:                        types.ReturnValueAllNew,
		ReturnValuesOnConditionCheckFailure: types.ReturnValuesOnConditionCheckFailureAllOld,
	})
	var failed *types.ConditionalCheckFailedException
	switch {
	case errors.As(err, &failed):
		return nil, t.refused(ctx, key, from, failed.Item)
	case err != nil:
		return nil, fmt.Errorf("store: transition of %s: %w", key, err)
	}
	return out.Attributes, nil
}

// refused says why a transition's condition failed, from the item as the
// failure returned it, or as a strongly consistent read finds it when the
// failure returned nothing.
func (t *Table) refused(ctx context.Context, key Key, from state.Version, current Item) error {
	if len(current) == 0 {
		it, err := t.Get(ctx, key, true)
		if err != nil {
			return fmt.Errorf("store: transition of %s: %w", key, err)
		}
		current = it
	}
	var v state.Version
	if err := attributevalue.Unmarshal(current[VersionAttribute], &v); err != nil || current[VersionAttribute] == nil {
		return fmt.Errorf("store: transition of %s: the item has no version", key)
	}
	if v != from {
		return ErrStale{Current: v}
	}
	return &ConditionError{Key: key, Current: current}
}
