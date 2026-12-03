// Package provision creates the AWS resources internal/infra/defs
// describes (the table with its indexes, stream and TTL, the queues and
// the buckets) through the real AWS SDK clients. The local stack runs it
// against the emulators; it changes nothing that already exists, so a
// second run is a no-op.
package provision

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"

	"github.com/steading-ai/thresh/internal/infra/defs"
)

// Clients are the SDK clients provisioning uses.
type Clients struct {
	DynamoDB *dynamodb.Client
	SQS      *sqs.Client
	S3       *s3.Client
}

// Created names one resource a run created.
type Created struct {
	Kind, Name string
}

// Run creates every resource that doesn't exist yet and returns what it
// created, in order.
func Run(ctx context.Context, c Clients) ([]Created, error) {
	var created []Created
	made, err := table(ctx, c.DynamoDB, defs.Thresh)
	if err != nil {
		return created, fmt.Errorf("table %s: %w", defs.Thresh.Name, err)
	}
	if made {
		created = append(created, Created{"table", defs.Thresh.Name})
	}
	for _, q := range defs.Queues {
		made, err := queue(ctx, c.SQS, q)
		if err != nil {
			return created, fmt.Errorf("queue %s: %w", q.Name, err)
		}
		if made {
			created = append(created, Created{"queue", q.Name})
		}
	}
	for _, b := range defs.Buckets {
		made, err := bucket(ctx, c.S3, b)
		if err != nil {
			return created, fmt.Errorf("bucket %s: %w", b.Name, err)
		}
		if made {
			created = append(created, Created{"bucket", b.Name})
		}
	}
	return created, nil
}

func table(ctx context.Context, db *dynamodb.Client, t defs.Table) (bool, error) {
	_, err := db.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: &t.Name})
	var missing *ddbtypes.ResourceNotFoundException
	switch {
	case err == nil:
		return false, nil
	case !errors.As(err, &missing):
		return false, err
	}

	attrs := map[string]bool{t.PartitionKey: true, t.SortKey: true}
	in := &dynamodb.CreateTableInput{
		TableName:   &t.Name,
		BillingMode: ddbtypes.BillingModePayPerRequest,
		KeySchema:   keySchema(t.PartitionKey, t.SortKey),
		StreamSpecification: &ddbtypes.StreamSpecification{
			StreamEnabled:  aws.Bool(true),
			StreamViewType: ddbtypes.StreamViewType(t.StreamView),
		},
	}
	for _, ix := range t.Indexes {
		attrs[ix.PartitionKey], attrs[ix.SortKey] = true, true
		in.GlobalSecondaryIndexes = append(in.GlobalSecondaryIndexes, ddbtypes.GlobalSecondaryIndex{
			IndexName:  aws.String(ix.Name),
			KeySchema:  keySchema(ix.PartitionKey, ix.SortKey),
			Projection: &ddbtypes.Projection{ProjectionType: ddbtypes.ProjectionTypeAll},
		})
	}
	for _, name := range sortedKeys(attrs) {
		in.AttributeDefinitions = append(in.AttributeDefinitions, ddbtypes.AttributeDefinition{
			AttributeName: aws.String(name), AttributeType: ddbtypes.ScalarAttributeTypeS,
		})
	}
	if _, err := db.CreateTable(ctx, in); err != nil {
		var inUse *ddbtypes.ResourceInUseException
		if errors.As(err, &inUse) {
			return false, nil
		}
		return false, err
	}
	waiter := dynamodb.NewTableExistsWaiter(db)
	if err := waiter.Wait(ctx, &dynamodb.DescribeTableInput{TableName: &t.Name}, tableWait); err != nil {
		return true, err
	}
	_, err = db.UpdateTimeToLive(ctx, &dynamodb.UpdateTimeToLiveInput{
		TableName: &t.Name,
		TimeToLiveSpecification: &ddbtypes.TimeToLiveSpecification{
			AttributeName: aws.String(t.TTLAttribute), Enabled: aws.Bool(true),
		},
	})
	return true, err
}

func keySchema(partition, sort string) []ddbtypes.KeySchemaElement {
	return []ddbtypes.KeySchemaElement{
		{AttributeName: aws.String(partition), KeyType: ddbtypes.KeyTypeHash},
		{AttributeName: aws.String(sort), KeyType: ddbtypes.KeyTypeRange},
	}
}

func queue(ctx context.Context, q *sqs.Client, d defs.Queue) (bool, error) {
	if _, err := q.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{QueueName: &d.Name}); err == nil {
		return false, nil
	} else if !isQueueMissing(err) {
		return false, err
	}

	attrs := map[string]string{}
	if d.FIFO {
		attrs[string(sqstypes.QueueAttributeNameFifoQueue)] = "true"
	}
	if d.HighThroughput {
		attrs[string(sqstypes.QueueAttributeNameDeduplicationScope)] = "messageGroup"
		attrs[string(sqstypes.QueueAttributeNameFifoThroughputLimit)] = "perMessageGroupId"
	}
	if d.VisibilityTimeout > 0 {
		attrs[string(sqstypes.QueueAttributeNameVisibilityTimeout)] = strconv.Itoa(d.VisibilityTimeout)
	}
	if d.DeadLetter != "" {
		arn, err := queueARN(ctx, q, d.DeadLetter)
		if err != nil {
			return false, fmt.Errorf("dead-letter queue %s: %w", d.DeadLetter, err)
		}
		policy, err := json.Marshal(map[string]string{
			"deadLetterTargetArn": arn, "maxReceiveCount": strconv.Itoa(d.MaxReceives),
		})
		if err != nil {
			return false, err
		}
		attrs[string(sqstypes.QueueAttributeNameRedrivePolicy)] = string(policy)
	}
	_, err := q.CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: &d.Name, Attributes: attrs})
	return err == nil, err
}

func queueARN(ctx context.Context, q *sqs.Client, name string) (string, error) {
	u, err := q.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{QueueName: &name})
	if err != nil {
		return "", err
	}
	out, err := q.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{
		QueueUrl: u.QueueUrl, AttributeNames: []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameQueueArn},
	})
	if err != nil {
		return "", err
	}
	return out.Attributes[string(sqstypes.QueueAttributeNameQueueArn)], nil
}

func isQueueMissing(err error) bool {
	var missing *sqstypes.QueueDoesNotExist
	return errors.As(err, &missing)
}

func bucket(ctx context.Context, c *s3.Client, b defs.Bucket) (bool, error) {
	_, err := c.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: &b.Name})
	var owned *s3types.BucketAlreadyOwnedByYou
	var exists *s3types.BucketAlreadyExists
	switch {
	case err == nil:
		return true, nil
	case errors.As(err, &owned), errors.As(err, &exists):
		return false, nil
	}
	return false, err
}
