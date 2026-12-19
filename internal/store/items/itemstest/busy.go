package itemstest

import (
	"context"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
)

// BusyGlobalCounter is a DynamoDB holding only the global capacity
// counter, with Limit, which reservations and releases always hold: every
// put and update fails with a TransactionConflictException, as a plain
// write of an item a transaction holds does. It counts those Writes. Any
// other call panics.
type BusyGlobalCounter struct {
	store.API
	Limit  int
	Writes int
}

// GetItem implements store.API: the counter, or no item for any other key.
func (b *BusyGlobalCounter) GetItem(_ context.Context, in *dynamodb.GetItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	if pk, _ := in.Key["pk"].(*types.AttributeValueMemberS); pk == nil || pk.Value != items.GlobalCapacityKey.PK {
		return &dynamodb.GetItemOutput{}, nil
	}
	return &dynamodb.GetItemOutput{Item: store.Item{
		"pk":     &types.AttributeValueMemberS{Value: items.GlobalCapacityKey.PK},
		"sk":     &types.AttributeValueMemberS{Value: items.GlobalCapacityKey.SK},
		"in_use": &types.AttributeValueMemberN{Value: "7"},
		"limit":  &types.AttributeValueMemberN{Value: fmt.Sprint(b.Limit)},
	}}, nil
}

// PutItem implements store.API.
func (b *BusyGlobalCounter) PutItem(context.Context, *dynamodb.PutItemInput, ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error) {
	b.Writes++
	return nil, conflict()
}

// UpdateItem implements store.API.
func (b *BusyGlobalCounter) UpdateItem(context.Context, *dynamodb.UpdateItemInput, ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error) {
	b.Writes++
	return nil, conflict()
}

func conflict() error {
	return &types.TransactionConflictException{Message: aws.String("Transaction is ongoing for the item")}
}
