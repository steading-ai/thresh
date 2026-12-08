package store

import (
	"context"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/steading-ai/thresh/internal/meter"
)

// metered asks DynamoDB for the capacity each call consumes and counts it
// against the meter the call's context carries (internal/meter), as read
// by a get, query or scan and as written by a put, update or transaction,
// whose condition checks count with its writes. A call
// that fails returns no consumed capacity, so it counts nothing, though a
// refused conditional write or a canceled transaction is charged: the
// count understates the writes that contend.
type metered struct{ api API }

const total = types.ReturnConsumedCapacityTotal

func units(cs ...*types.ConsumedCapacity) float64 {
	var n float64
	for _, c := range cs {
		if c != nil {
			n += aws.ToFloat64(c.CapacityUnits)
		}
	}
	return n
}

func each(cs []types.ConsumedCapacity) []*types.ConsumedCapacity {
	out := make([]*types.ConsumedCapacity, len(cs))
	for i := range cs {
		out[i] = &cs[i]
	}
	return out
}

func (m metered) GetItem(ctx context.Context, in *dynamodb.GetItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	in.ReturnConsumedCapacity = total
	out, err := m.api.GetItem(ctx, in, opts...)
	if err == nil {
		meter.Read(ctx, units(out.ConsumedCapacity))
	}
	return out, err
}

func (m metered) PutItem(ctx context.Context, in *dynamodb.PutItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error) {
	in.ReturnConsumedCapacity = total
	out, err := m.api.PutItem(ctx, in, opts...)
	if err == nil {
		meter.Write(ctx, units(out.ConsumedCapacity))
	}
	return out, err
}

func (m metered) UpdateItem(ctx context.Context, in *dynamodb.UpdateItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error) {
	in.ReturnConsumedCapacity = total
	out, err := m.api.UpdateItem(ctx, in, opts...)
	if err == nil {
		meter.Write(ctx, units(out.ConsumedCapacity))
	}
	return out, err
}

func (m metered) TransactWriteItems(ctx context.Context, in *dynamodb.TransactWriteItemsInput, opts ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error) {
	in.ReturnConsumedCapacity = total
	out, err := m.api.TransactWriteItems(ctx, in, opts...)
	if err == nil {
		meter.Write(ctx, units(each(out.ConsumedCapacity)...))
	}
	return out, err
}

func (m metered) Query(ctx context.Context, in *dynamodb.QueryInput, opts ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error) {
	in.ReturnConsumedCapacity = total
	out, err := m.api.Query(ctx, in, opts...)
	if err == nil {
		meter.Read(ctx, units(out.ConsumedCapacity))
	}
	return out, err
}

func (m metered) Scan(ctx context.Context, in *dynamodb.ScanInput, opts ...func(*dynamodb.Options)) (*dynamodb.ScanOutput, error) {
	in.ReturnConsumedCapacity = total
	out, err := m.api.Scan(ctx, in, opts...)
	if err == nil {
		meter.Read(ctx, units(out.ConsumedCapacity))
	}
	return out, err
}

func (m metered) BatchGetItem(ctx context.Context, in *dynamodb.BatchGetItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.BatchGetItemOutput, error) {
	in.ReturnConsumedCapacity = total
	out, err := m.api.BatchGetItem(ctx, in, opts...)
	if err == nil {
		meter.Read(ctx, units(each(out.ConsumedCapacity)...))
	}
	return out, err
}
