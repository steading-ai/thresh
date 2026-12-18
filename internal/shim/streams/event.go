package streams

import (
	"fmt"

	"github.com/aws/aws-lambda-go/events"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodbstreams/types"
)

// Event returns the payload Lambda sends a function for a batch of stream
// records (https://docs.aws.amazon.com/lambda/latest/dg/with-ddb.html).
func Event(streamArn string, records []types.Record) (events.DynamoDBEvent, error) {
	e := events.DynamoDBEvent{Records: make([]events.DynamoDBEventRecord, len(records))}
	for i, r := range records {
		out := events.DynamoDBEventRecord{
			AWSRegion:      aws.ToString(r.AwsRegion),
			EventID:        aws.ToString(r.EventID),
			EventName:      string(r.EventName),
			EventSource:    aws.ToString(r.EventSource),
			EventVersion:   aws.ToString(r.EventVersion),
			EventSourceArn: streamArn,
		}
		if r.UserIdentity != nil {
			out.UserIdentity = &events.DynamoDBUserIdentity{
				Type:        aws.ToString(r.UserIdentity.Type),
				PrincipalID: aws.ToString(r.UserIdentity.PrincipalId),
			}
		}
		if c := r.Dynamodb; c != nil {
			var err error
			out.Change = events.DynamoDBStreamRecord{
				SequenceNumber: aws.ToString(c.SequenceNumber),
				SizeBytes:      aws.ToInt64(c.SizeBytes),
				StreamViewType: string(c.StreamViewType),
			}
			if c.ApproximateCreationDateTime != nil {
				out.Change.ApproximateCreationDateTime = events.SecondsEpochTime{Time: *c.ApproximateCreationDateTime}
			}
			if out.Change.Keys, err = attributes(c.Keys); err != nil {
				return e, err
			}
			if out.Change.NewImage, err = attributes(c.NewImage); err != nil {
				return e, err
			}
			if out.Change.OldImage, err = attributes(c.OldImage); err != nil {
				return e, err
			}
		}
		e.Records[i] = out
	}
	return e, nil
}

func attributes(in map[string]types.AttributeValue) (map[string]events.DynamoDBAttributeValue, error) {
	if in == nil {
		return nil, nil
	}
	out := make(map[string]events.DynamoDBAttributeValue, len(in))
	for k, v := range in {
		a, err := attribute(v)
		if err != nil {
			return nil, fmt.Errorf("attribute %s: %w", k, err)
		}
		out[k] = a
	}
	return out, nil
}

func attribute(v types.AttributeValue) (events.DynamoDBAttributeValue, error) {
	switch v := v.(type) {
	case *types.AttributeValueMemberS:
		return events.NewStringAttribute(v.Value), nil
	case *types.AttributeValueMemberN:
		return events.NewNumberAttribute(v.Value), nil
	case *types.AttributeValueMemberB:
		return events.NewBinaryAttribute(v.Value), nil
	case *types.AttributeValueMemberBOOL:
		return events.NewBooleanAttribute(v.Value), nil
	case *types.AttributeValueMemberNULL:
		return events.NewNullAttribute(), nil
	case *types.AttributeValueMemberSS:
		return events.NewStringSetAttribute(v.Value), nil
	case *types.AttributeValueMemberNS:
		return events.NewNumberSetAttribute(v.Value), nil
	case *types.AttributeValueMemberBS:
		return events.NewBinarySetAttribute(v.Value), nil
	case *types.AttributeValueMemberM:
		m, err := attributes(v.Value)
		if err != nil {
			return events.DynamoDBAttributeValue{}, err
		}
		return events.NewMapAttribute(m), nil
	case *types.AttributeValueMemberL:
		l := make([]events.DynamoDBAttributeValue, len(v.Value))
		for i, item := range v.Value {
			a, err := attribute(item)
			if err != nil {
				return events.DynamoDBAttributeValue{}, err
			}
			l[i] = a
		}
		return events.NewListAttribute(l), nil
	default:
		return events.DynamoDBAttributeValue{}, fmt.Errorf("unknown attribute value %T", v)
	}
}
