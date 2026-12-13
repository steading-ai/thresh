package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// Scan reads every item of the table that filter keeps, strongly
// consistent, calling fn with each page. It reads the whole table, so it
// is for audits, not request paths.
func (t *Table) Scan(ctx context.Context, filter expression.ConditionBuilder, fn func([]Item) error) error {
	expr, err := expression.NewBuilder().WithFilter(filter).Build()
	if err != nil {
		return fmt.Errorf("store: scan: %w", err)
	}
	in := &dynamodb.ScanInput{
		TableName:                 &t.name,
		ConsistentRead:            aws.Bool(true),
		FilterExpression:          expr.Filter(),
		ExpressionAttributeNames:  expr.Names(),
		ExpressionAttributeValues: expr.Values(),
	}
	for {
		page, err := t.api.Scan(ctx, in)
		if err != nil {
			return fmt.Errorf("store: scan: %w", err)
		}
		if err := fn(page.Items); err != nil {
			return err
		}
		if len(page.LastEvaluatedKey) == 0 {
			return nil
		}
		in.ExclusiveStartKey = page.LastEvaluatedKey
	}
}

// Range lists the items of partition pk whose sort keys start with
// skPrefix, with a strongly consistent read.
func (t *Table) Range(ctx context.Context, pk, skPrefix string) ([]Item, error) {
	key := expression.Key("pk").Equal(expression.Value(pk))
	if skPrefix != "" {
		key = key.And(expression.Key("sk").BeginsWith(skPrefix))
	}
	expr, err := expression.NewBuilder().WithKeyCondition(key).Build()
	if err != nil {
		return nil, fmt.Errorf("store: range of %s: %w", pk, err)
	}
	in := &dynamodb.QueryInput{
		TableName:                 &t.name,
		ConsistentRead:            aws.Bool(true),
		KeyConditionExpression:    expr.KeyCondition(),
		ExpressionAttributeNames:  expr.Names(),
		ExpressionAttributeValues: expr.Values(),
	}
	var out []Item
	for {
		page, err := t.api.Query(ctx, in)
		if err != nil {
			return nil, fmt.Errorf("store: range of %s: %w", pk, err)
		}
		out = append(out, page.Items...)
		if len(page.LastEvaluatedKey) == 0 {
			return out, nil
		}
		in.ExclusiveStartKey = page.LastEvaluatedKey
	}
}

// Update applies update to the item at key when cond holds, or always when
// cond is unset, for an item that carries no version. It returns an error
// wrapping ErrNotFound when the item doesn't exist, and a *ConditionError
// when cond failed.
func (t *Table) Update(ctx context.Context, key Key, update expression.UpdateBuilder, cond expression.ConditionBuilder) (Item, error) {
	exists := expression.AttributeExists(expression.Name("pk"))
	if cond.IsSet() {
		exists = exists.And(cond)
	}
	expr, err := expression.NewBuilder().WithUpdate(update).WithCondition(exists).Build()
	if err != nil {
		return nil, fmt.Errorf("store: update of %s: %w", key, err)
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
		current := failed.Item
		if len(current) == 0 {
			if current, err = t.Get(ctx, key, true); err != nil {
				return nil, fmt.Errorf("store: update of %s: %w", key, err)
			}
		}
		return nil, &ConditionError{Key: key, Current: current}
	case err != nil:
		return nil, fmt.Errorf("store: update of %s: %w", key, err)
	}
	return out.Attributes, nil
}

// Index lists up to limit items of a global secondary index's partition,
// in sort-key order, where attr is the index's partition key attribute.
// An index is eventually consistent, so an item written just now may be
// missing.
func (t *Table) Index(ctx context.Context, index, attr, pk string, limit int32) ([]Item, error) {
	key := expression.Key(attr).Equal(expression.Value(pk))
	expr, err := expression.NewBuilder().WithKeyCondition(key).Build()
	if err != nil {
		return nil, fmt.Errorf("store: %s of %s: %w", index, pk, err)
	}
	page, err := t.api.Query(ctx, &dynamodb.QueryInput{
		TableName:                 &t.name,
		IndexName:                 &index,
		KeyConditionExpression:    expr.KeyCondition(),
		ExpressionAttributeNames:  expr.Names(),
		ExpressionAttributeValues: expr.Values(),
		Limit:                     &limit,
	})
	if err != nil {
		return nil, fmt.Errorf("store: %s of %s: %w", index, pk, err)
	}
	return page.Items, nil
}

// IndexAll lists every item of index whose partition attribute attr is
// pk, in sort-key order, reading page after page. Index reads are
// eventually consistent.
func (t *Table) IndexAll(ctx context.Context, index, attr, pk string) ([]Item, error) {
	key := expression.Key(attr).Equal(expression.Value(pk))
	expr, err := expression.NewBuilder().WithKeyCondition(key).Build()
	if err != nil {
		return nil, fmt.Errorf("store: %s of %s: %w", index, pk, err)
	}
	in := &dynamodb.QueryInput{
		TableName:                 &t.name,
		IndexName:                 &index,
		KeyConditionExpression:    expr.KeyCondition(),
		ExpressionAttributeNames:  expr.Names(),
		ExpressionAttributeValues: expr.Values(),
	}
	var out []Item
	for {
		page, err := t.api.Query(ctx, in)
		if err != nil {
			return nil, fmt.Errorf("store: %s of %s: %w", index, pk, err)
		}
		out = append(out, page.Items...)
		if len(page.LastEvaluatedKey) == 0 {
			return out, nil
		}
		in.ExclusiveStartKey = page.LastEvaluatedKey
	}
}

// Pages reads the items of partition pk whose sort keys are in [from,
// to], in sort-key order, calling fn with each page of at most limit
// items, or DynamoDB's own page size when limit is 0, until the range ends or fn returns false or an error.
func (t *Table) Pages(ctx context.Context, pk, from, to string, consistent bool, limit int32, fn func([]Item) (bool, error)) error {
	key := expression.Key("pk").Equal(expression.Value(pk)).And(expression.Key("sk").Between(expression.Value(from), expression.Value(to)))
	expr, err := expression.NewBuilder().WithKeyCondition(key).Build()
	if err != nil {
		return fmt.Errorf("store: pages of %s: %w", pk, err)
	}
	in := &dynamodb.QueryInput{
		TableName:                 &t.name,
		ConsistentRead:            aws.Bool(consistent),
		KeyConditionExpression:    expr.KeyCondition(),
		ExpressionAttributeNames:  expr.Names(),
		ExpressionAttributeValues: expr.Values(),
	}
	if limit > 0 {
		in.Limit = aws.Int32(limit)
	}
	for {
		page, err := t.api.Query(ctx, in)
		if err != nil {
			return fmt.Errorf("store: pages of %s: %w", pk, err)
		}
		more, err := fn(page.Items)
		if err != nil || !more || len(page.LastEvaluatedKey) == 0 {
			return err
		}
		in.ExclusiveStartKey = page.LastEvaluatedKey
	}
}

// Last returns the item of partition pk with the highest sort key in
// [from, to], or an error wrapping ErrNotFound when there is none.
func (t *Table) Last(ctx context.Context, pk, from, to string, consistent bool) (Item, error) {
	key := expression.Key("pk").Equal(expression.Value(pk)).And(expression.Key("sk").Between(expression.Value(from), expression.Value(to)))
	expr, err := expression.NewBuilder().WithKeyCondition(key).Build()
	if err != nil {
		return nil, fmt.Errorf("store: last of %s: %w", pk, err)
	}
	page, err := t.api.Query(ctx, &dynamodb.QueryInput{
		TableName:                 &t.name,
		ConsistentRead:            aws.Bool(consistent),
		KeyConditionExpression:    expr.KeyCondition(),
		ExpressionAttributeNames:  expr.Names(),
		ExpressionAttributeValues: expr.Values(),
		Limit:                     aws.Int32(1),
		ScanIndexForward:          aws.Bool(false),
	})
	if err != nil {
		return nil, fmt.Errorf("store: last of %s: %w", pk, err)
	}
	if len(page.Items) == 0 {
		return nil, fmt.Errorf("store: last of %s in [%s, %s]: %w", pk, from, to, ErrNotFound)
	}
	return page.Items[0], nil
}

// IndexBefore lists up to limit items of a global secondary index's
// partition whose sort key, the attribute sk, is at most bound, in
// sort-key order, where attr is the index's partition key attribute. An
// index is eventually consistent, so an item written just now may be
// missing.
func (t *Table) IndexBefore(ctx context.Context, index, attr, pk, sk, bound string, limit int32) ([]Item, error) {
	key := expression.Key(attr).Equal(expression.Value(pk)).And(expression.Key(sk).LessThanEqual(expression.Value(bound)))
	expr, err := expression.NewBuilder().WithKeyCondition(key).Build()
	if err != nil {
		return nil, fmt.Errorf("store: %s of %s: %w", index, pk, err)
	}
	page, err := t.api.Query(ctx, &dynamodb.QueryInput{
		TableName:                 &t.name,
		IndexName:                 &index,
		KeyConditionExpression:    expr.KeyCondition(),
		ExpressionAttributeNames:  expr.Names(),
		ExpressionAttributeValues: expr.Values(),
		Limit:                     &limit,
	})
	if err != nil {
		return nil, fmt.Errorf("store: %s of %s: %w", index, pk, err)
	}
	return page.Items, nil
}

// IndexPage reads one page of at most limit items of a global secondary
// index's partition, where attr is the index's partition key attribute:
// in sort-key order, or the reverse when backward, starting after start,
// the key of an item of the index, or from the first when start is nil.
// It returns the page and the key to start the next page after, which is
// nil when the partition has no more. An index is eventually consistent,
// so an item written just now may be missing.
func (t *Table) IndexPage(ctx context.Context, index, attr, pk string, limit int32, backward bool, start Item) ([]Item, Item, error) {
	key := expression.Key(attr).Equal(expression.Value(pk))
	expr, err := expression.NewBuilder().WithKeyCondition(key).Build()
	if err != nil {
		return nil, nil, fmt.Errorf("store: %s of %s: %w", index, pk, err)
	}
	page, err := t.api.Query(ctx, &dynamodb.QueryInput{
		TableName:                 &t.name,
		IndexName:                 &index,
		KeyConditionExpression:    expr.KeyCondition(),
		ExpressionAttributeNames:  expr.Names(),
		ExpressionAttributeValues: expr.Values(),
		Limit:                     &limit,
		ScanIndexForward:          aws.Bool(!backward),
		ExclusiveStartKey:         start,
	})
	if err != nil {
		return nil, nil, fmt.Errorf("store: %s of %s: %w", index, pk, err)
	}
	if len(page.LastEvaluatedKey) == 0 {
		return page.Items, nil, nil
	}
	return page.Items, page.LastEvaluatedKey, nil
}

// Dump writes every item of the table to w as JSON, one item a line, a
// binary attribute as base64. It reads the whole table, so it is for audits
// and debugging, such as checking that no item holds a credential.
func (t *Table) Dump(ctx context.Context, w io.Writer) error {
	enc := json.NewEncoder(w)
	return t.Scan(ctx, expression.AttributeExists(expression.Name("pk")), func(page []Item) error {
		for _, it := range page {
			var v map[string]any
			if err := attributevalue.UnmarshalMap(it, &v); err != nil {
				return fmt.Errorf("store: dump: %w", err)
			}
			if err := enc.Encode(v); err != nil {
				return fmt.Errorf("store: dump: %w", err)
			}
		}
		return nil
	})
}
