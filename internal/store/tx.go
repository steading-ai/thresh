package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// MaxTxActions is the most actions one TransactWriteItems takes
// (https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/ServiceQuotas.html).
const MaxTxActions = 100

var (
	// ErrTooManyActions reports a Tx over MaxTxActions.
	ErrTooManyActions = errors.New("store: transaction has too many actions")
	// ErrDuplicateKey reports a Tx with two actions on one item, which
	// DynamoDB refuses.
	ErrDuplicateKey = errors.New("store: transaction acts twice on one item")
	// ErrEmptyTx reports a Tx with no actions.
	ErrEmptyTx = errors.New("store: transaction has no actions")
)

// Action names what one action of a Tx does.
type Action string

// The actions a Tx can hold.
const (
	ActionPut            Action = "Put"
	ActionUpdate         Action = "Update"
	ActionConditionCheck Action = "ConditionCheck"
	ActionDelete         Action = "Delete"
)

type action struct {
	kind      Action
	key       Key
	item      Item
	update    expression.UpdateBuilder
	condition expression.ConditionBuilder
	err       error
}

// Tx collects the actions of one TransactWriteItems. Its methods return
// it, to chain; Table.Write checks and sends it.
type Tx struct {
	actions []action
}

// Put writes item, which carries its key, when cond holds or cond is
// unset.
func (tx *Tx) Put(item Item, cond expression.ConditionBuilder) *Tx {
	key, err := KeyOf(item)
	tx.actions = append(tx.actions, action{kind: ActionPut, key: key, item: item, condition: cond, err: err})
	return tx
}

// Update applies update to the item at key when cond holds or cond is
// unset.
func (tx *Tx) Update(key Key, update expression.UpdateBuilder, cond expression.ConditionBuilder) *Tx {
	tx.actions = append(tx.actions, action{kind: ActionUpdate, key: key, update: update, condition: cond})
	return tx
}

// ConditionCheck fails the transaction unless cond holds for the item at
// key.
func (tx *Tx) ConditionCheck(key Key, cond expression.ConditionBuilder) *Tx {
	tx.actions = append(tx.actions, action{kind: ActionConditionCheck, key: key, condition: cond})
	return tx
}

// Delete removes the item at key when cond holds or cond is unset.
func (tx *Tx) Delete(key Key, cond expression.ConditionBuilder) *Tx {
	tx.actions = append(tx.actions, action{kind: ActionDelete, key: key, condition: cond})
	return tx
}

// Len is the number of actions.
func (tx *Tx) Len() int { return len(tx.actions) }

// check refuses what DynamoDB would: no actions, more than MaxTxActions,
// and two actions on one key.
func (tx *Tx) check() error {
	switch n := len(tx.actions); {
	case n == 0:
		return ErrEmptyTx
	case n > MaxTxActions:
		return fmt.Errorf("%w: %d, at most %d", ErrTooManyActions, n, MaxTxActions)
	}
	first := map[Key]int{}
	for i, a := range tx.actions {
		if a.err != nil {
			return fmt.Errorf("store: transaction action %d (%s): %w", i, a.kind, a.err)
		}
		if j, ok := first[a.key]; ok {
			return fmt.Errorf("%w: actions %d and %d both act on %s", ErrDuplicateKey, j, i, a.key)
		}
		first[a.key] = i
	}
	return nil
}

// TxError reports the action that cancelled a transaction: its index in
// the Tx, its key and kind, and DynamoDB's reason. Current is the item as
// it was when a condition failed, when DynamoDB returned it.
type TxError struct {
	Index   int
	Key     Key
	Action  Action
	Code    string
	Message string
	Current Item
	cause   *types.TransactionCanceledException
}

// The cancellation reason codes a caller acts on
// (https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_TransactWriteItems.html).
const (
	CodeConditionalCheckFailed = "ConditionalCheckFailed"
	CodeTransactionConflict    = "TransactionConflict"
	CodeThrottlingError        = "ThrottlingError"
)

func (e *TxError) Error() string {
	return fmt.Sprintf("store: transaction cancelled by action %d (%s on %s): %s", e.Index, e.Action, e.Key, e.Code)
}

// Unwrap returns DynamoDB's cancellation.
func (e *TxError) Unwrap() error { return e.cause }

// Retryable reports a cancellation that sending the same transaction again
// may get past: a conflict with another write, or throttling. A failed
// condition is not one; the caller rereads and decides again.
func (e *TxError) Retryable() bool {
	return e.Code == CodeTransactionConflict || e.Code == CodeThrottlingError
}

// Write sends tx as one TransactWriteItems. It refuses a Tx DynamoDB
// would refuse before any network call. When DynamoDB cancels the
// transaction it returns a *TxError naming the first action whose reason
// isn't None.
func (t *Table) Write(ctx context.Context, tx *Tx) error {
	if err := tx.check(); err != nil {
		return err
	}
	items := make([]types.TransactWriteItem, len(tx.actions))
	for i, a := range tx.actions {
		w, err := t.writeItem(a)
		if err != nil {
			return fmt.Errorf("store: transaction action %d (%s on %s): %w", i, a.kind, a.key, err)
		}
		items[i] = w
	}
	_, err := t.api.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: items})
	var cancelled *types.TransactionCanceledException
	if errors.As(err, &cancelled) {
		for i, r := range cancelled.CancellationReasons {
			if i >= len(tx.actions) || r.Code == nil || *r.Code == "None" {
				continue
			}
			return &TxError{
				Index:   i,
				Key:     tx.actions[i].key,
				Action:  tx.actions[i].kind,
				Code:    *r.Code,
				Message: aws.ToString(r.Message),
				Current: r.Item,
				cause:   cancelled,
			}
		}
	}
	if err != nil {
		return fmt.Errorf("store: transaction: %w", err)
	}
	return nil
}

func (t *Table) writeItem(a action) (types.TransactWriteItem, error) {
	b := expression.NewBuilder()
	hasCond := a.condition.IsSet()
	if hasCond {
		b = b.WithCondition(a.condition)
	}
	if a.kind == ActionUpdate {
		b = b.WithUpdate(a.update)
	}
	var expr expression.Expression
	if hasCond || a.kind == ActionUpdate {
		var err error
		if expr, err = b.Build(); err != nil {
			return types.TransactWriteItem{}, err
		}
	}
	failure := types.ReturnValuesOnConditionCheckFailureAllOld
	switch a.kind {
	case ActionPut:
		return types.TransactWriteItem{Put: &types.Put{
			TableName: &t.name, Item: a.item,
			ConditionExpression: expr.Condition(), ExpressionAttributeNames: expr.Names(), ExpressionAttributeValues: expr.Values(),
			ReturnValuesOnConditionCheckFailure: failure,
		}}, nil
	case ActionUpdate:
		return types.TransactWriteItem{Update: &types.Update{
			TableName: &t.name, Key: a.key.attributes(), UpdateExpression: expr.Update(),
			ConditionExpression: expr.Condition(), ExpressionAttributeNames: expr.Names(), ExpressionAttributeValues: expr.Values(),
			ReturnValuesOnConditionCheckFailure: failure,
		}}, nil
	case ActionConditionCheck:
		if !hasCond {
			return types.TransactWriteItem{}, errors.New("a condition check needs a condition")
		}
		return types.TransactWriteItem{ConditionCheck: &types.ConditionCheck{
			TableName: &t.name, Key: a.key.attributes(),
			ConditionExpression: expr.Condition(), ExpressionAttributeNames: expr.Names(), ExpressionAttributeValues: expr.Values(),
			ReturnValuesOnConditionCheckFailure: failure,
		}}, nil
	default:
		return types.TransactWriteItem{Delete: &types.Delete{
			TableName: &t.name, Key: a.key.attributes(),
			ConditionExpression: expr.Condition(), ExpressionAttributeNames: expr.Names(), ExpressionAttributeValues: expr.Values(),
			ReturnValuesOnConditionCheckFailure: failure,
		}}, nil
	}
}
