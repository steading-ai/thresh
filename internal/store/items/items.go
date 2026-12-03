// Package items encodes and decodes the store's typed items, keyed as
// docs/data-model.md lays them out. Each type has only the attributes the
// code that uses it needs so far; later work adds its own.
package items

import (
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/steading-ai/thresh/internal/store"
)

// Keyed is an item that knows its key.
type Keyed interface {
	Key() store.Key
}

// Parented is an item listed under a parent through the by_parent index.
// A zero Parent lists it under none.
type Parented interface {
	Parent() store.Key
}

// The by_parent index's key attributes (docs/data-model.md, "Indexes").
const (
	parentPK = "parent_pk"
	parentSK = "parent_sk"
)

// Encode returns v's attributes with its key and, for a Parented item, its
// by_parent keys.
func Encode(v Keyed) (store.Item, error) {
	it, err := attributevalue.MarshalMap(v)
	if err != nil {
		return nil, fmt.Errorf("items: encode %T: %w", v, err)
	}
	k := v.Key()
	it["pk"] = &types.AttributeValueMemberS{Value: k.PK}
	it["sk"] = &types.AttributeValueMemberS{Value: k.SK}
	if p, ok := v.(Parented); ok && p.Parent() != (store.Key{}) {
		pk := p.Parent()
		it[parentPK] = &types.AttributeValueMemberS{Value: pk.PK}
		it[parentSK] = &types.AttributeValueMemberS{Value: pk.SK}
	}
	return it, nil
}

// Decode reads an item into a T, ignoring its key attributes.
func Decode[T any](it store.Item) (T, error) {
	var v T
	if err := attributevalue.UnmarshalMap(it, &v); err != nil {
		return v, fmt.Errorf("items: decode %T: %w", v, err)
	}
	return v, nil
}

// N10 writes n zero-padded to 10 digits, the <n10> of docs/data-model.md.
func N10(n uint64) string { return fmt.Sprintf("%010d", n) }

// Time writes t in UTC with exactly three fractional digits, so times sort
// as strings (docs/data-model.md, "Formats").
func Time(t time.Time) string { return t.UTC().Format("2006-01-02T15:04:05.000Z") }
