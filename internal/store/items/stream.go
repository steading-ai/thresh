package items

import (
	"fmt"
	"strings"

	"github.com/aws/aws-lambda-go/events"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/steading-ai/thresh/internal/reactor"
	"github.com/steading-ai/thresh/internal/store"
)

// StreamCodec decodes the table's stream images into their item types, for
// the reactor.
type StreamCodec struct{}

// Decode implements reactor.Codec. An entity's own item has a sort key
// equal to its partition key's prefix, such as JOB#<id>/JOB; any other
// item, such as a step or a counter, decodes to no entity.
func (StreamCodec) Decode(key reactor.Key, image map[string]events.DynamoDBAttributeValue) (reactor.Entity, any, error) {
	prefix, _, _ := strings.Cut(key.PK, "#")
	if prefix != key.SK {
		return "", nil, nil
	}
	it, err := FromStream(image)
	if err != nil {
		return "", nil, err
	}
	var v any
	switch entity := reactor.Entity(prefix); entity {
	case reactor.EntityBuild:
		v, err = Decode[Build](it)
	case reactor.EntityJob:
		v, err = Decode[Job](it)
	case reactor.EntityEnvironment:
		v, err = Decode[Environment](it)
	case reactor.EntityAgent:
		v, err = Decode[Agent](it)
	case reactor.EntityPipeline:
		v, err = Decode[Pipeline](it)
	default:
		return "", nil, nil
	}
	if err != nil {
		return "", nil, err
	}
	return reactor.Entity(prefix), v, nil
}

// FromStream converts a stream image into an item.
func FromStream(image map[string]events.DynamoDBAttributeValue) (store.Item, error) {
	it := make(store.Item, len(image))
	for name, v := range image {
		av, err := fromStream(v)
		if err != nil {
			return nil, fmt.Errorf("attribute %s: %w", name, err)
		}
		it[name] = av
	}
	return it, nil
}

func fromStream(v events.DynamoDBAttributeValue) (types.AttributeValue, error) {
	switch v.DataType() {
	case events.DataTypeString:
		return &types.AttributeValueMemberS{Value: v.String()}, nil
	case events.DataTypeNumber:
		return &types.AttributeValueMemberN{Value: v.Number()}, nil
	case events.DataTypeBinary:
		return &types.AttributeValueMemberB{Value: v.Binary()}, nil
	case events.DataTypeBoolean:
		return &types.AttributeValueMemberBOOL{Value: v.Boolean()}, nil
	case events.DataTypeNull:
		return &types.AttributeValueMemberNULL{Value: true}, nil
	case events.DataTypeStringSet:
		return &types.AttributeValueMemberSS{Value: v.StringSet()}, nil
	case events.DataTypeNumberSet:
		return &types.AttributeValueMemberNS{Value: v.NumberSet()}, nil
	case events.DataTypeBinarySet:
		return &types.AttributeValueMemberBS{Value: v.BinarySet()}, nil
	case events.DataTypeList:
		list := v.List()
		out := make([]types.AttributeValue, len(list))
		for i, e := range list {
			av, err := fromStream(e)
			if err != nil {
				return nil, err
			}
			out[i] = av
		}
		return &types.AttributeValueMemberL{Value: out}, nil
	case events.DataTypeMap:
		m, err := FromStream(v.Map())
		if err != nil {
			return nil, err
		}
		return &types.AttributeValueMemberM{Value: m}, nil
	}
	return nil, fmt.Errorf("unknown stream attribute type %d", v.DataType())
}
