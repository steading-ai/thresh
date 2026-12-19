// Package provision creates the AWS resources internal/infra/defs
// describes (the table with its indexes, stream and TTL, the queues, the
// buckets and the KMS keys) through the real AWS SDK clients. The local
// stack runs it against the emulators; it changes nothing that already
// exists, so a second run is a no-op.
package provision

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/aws/smithy-go"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/kms"
	kmstypes "github.com/aws/aws-sdk-go-v2/service/kms/types"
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
	// JobS3 holds the buckets jobs reach (defs.Bucket.JobReached); S3
	// when nil.
	JobS3 *s3.Client
	// KMS holds the keys; Run makes none when it is nil.
	KMS *kms.Client
}

// Changed names one resource a run created or brought into line with its
// definition.
type Changed struct {
	Kind, Name string
}

// Run creates every resource that doesn't exist yet, brings an existing
// one into line with its definition where that needs no recreation, and
// returns what it changed, in order. A resource that only recreation could
// fix is an error.
func Run(ctx context.Context, c Clients) ([]Changed, error) {
	var created []Changed
	made, err := table(ctx, c.DynamoDB, defs.Thresh)
	if err != nil {
		return created, fmt.Errorf("table %s: %w", defs.Thresh.Name, err)
	}
	if made {
		created = append(created, Changed{"table", defs.Thresh.Name})
	}
	for _, q := range defs.Queues {
		made, err := queue(ctx, c.SQS, q)
		if err != nil {
			return created, fmt.Errorf("queue %s: %w", q.Name, err)
		}
		if made {
			created = append(created, Changed{"queue", q.Name})
		}
	}
	for _, b := range defs.Buckets {
		s3c := c.S3
		if b.JobReached && c.JobS3 != nil {
			s3c = c.JobS3
		}
		made, err := bucket(ctx, s3c, b)
		if err != nil {
			return created, fmt.Errorf("bucket %s: %w", b.Name, err)
		}
		if made {
			created = append(created, Changed{"bucket", b.Name})
		}
	}
	if c.KMS == nil {
		return created, nil
	}
	for _, k := range defs.Keys {
		made, err := key(ctx, c.KMS, k)
		if err != nil {
			return created, fmt.Errorf("key %s: %w", k.Name, err)
		}
		if made {
			created = append(created, Changed{"key", k.Name})
		}
	}
	return created, nil
}

// key creates k, and its alias, when no key has the alias, and otherwise
// checks the key it names is k's spec and usage.
func key(ctx context.Context, c *kms.Client, k defs.Key) (bool, error) {
	out, err := c.DescribeKey(ctx, &kms.DescribeKeyInput{KeyId: aws.String(k.Alias())})
	var missing *kmstypes.NotFoundException
	switch {
	case err == nil:
		if got := out.KeyMetadata; string(got.KeySpec) != k.Spec || string(got.KeyUsage) != k.Usage {
			return false, fmt.Errorf("%s is %s for %s, not %s for %s; only recreating it can change that", k.Alias(), got.KeySpec, got.KeyUsage, k.Spec, k.Usage)
		}
		return false, nil
	case !errors.As(err, &missing):
		return false, err
	}
	made, err := c.CreateKey(ctx, &kms.CreateKeyInput{
		KeySpec:     kmstypes.KeySpec(k.Spec),
		KeyUsage:    kmstypes.KeyUsageType(k.Usage),
		Description: aws.String(k.Name + ", as internal/infra/defs declares it"),
	})
	if err != nil {
		return false, err
	}
	_, err = c.CreateAlias(ctx, &kms.CreateAliasInput{AliasName: aws.String(k.Alias()), TargetKeyId: made.KeyMetadata.KeyId})
	return err == nil, err
}

// DropTable deletes the table name, for specs that made a copy of a
// definition under a run's own name.
func DropTable(ctx context.Context, db *dynamodb.Client, name string) error {
	_, err := db.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: &name})
	return err
}

// EnsureTable creates t, or makes sure an existing table matches it, as
// Run does for every table of defs; suites use it for a table of their own.
func EnsureTable(ctx context.Context, db *dynamodb.Client, t defs.Table) (changed bool, err error) {
	return table(ctx, db, t)
}

// CheckTable reports, changing nothing, how the table named name differs
// from t: its stream, indexes and TTL. The aws suite checks a deployed
// table with it, whose name is the deployment's.
func CheckTable(ctx context.Context, cfg aws.Config, name string, t defs.Table) error {
	return checkTable(ctx, dynamodb.NewFromConfig(cfg), name, t)
}

func checkTable(ctx context.Context, db *dynamodb.Client, name string, t defs.Table) error {
	out, err := db.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: &name})
	if err != nil {
		return err
	}
	if err := matches(out.Table, t); err != nil {
		return err
	}
	ttl, err := db.DescribeTimeToLive(ctx, &dynamodb.DescribeTimeToLiveInput{TableName: &name})
	if err != nil {
		return err
	}
	if d := ttl.TimeToLiveDescription; d == nil || d.TimeToLiveStatus != ddbtypes.TimeToLiveStatusEnabled || aws.ToString(d.AttributeName) != t.TTLAttribute {
		return fmt.Errorf("the table %s doesn't expire items by %s", name, t.TTLAttribute)
	}
	return nil
}

// table creates t if it doesn't exist, then makes sure it matches t: an
// existing table gets TTL enabled if it lacks it, and a missing stream or
// index is an error, because only recreating the table can fix it. It
// reports whether it changed anything.
func table(ctx context.Context, db *dynamodb.Client, t defs.Table) (changed bool, err error) {
	_, err = db.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: &t.Name})
	var missing *ddbtypes.ResourceNotFoundException
	switch {
	case errors.As(err, &missing):
		created, err := createTable(ctx, db, t)
		if err != nil {
			return false, err
		}
		changed = created
	case err != nil:
		return false, err
	}

	// A table another run is still creating becomes active here.
	waiter := dynamodb.NewTableExistsWaiter(db, func(o *dynamodb.TableExistsWaiterOptions) {
		// The SDK's 20-second default would dominate a local run.
		o.MinDelay = time.Second
	})
	out, err := waiter.WaitForOutput(ctx, &dynamodb.DescribeTableInput{TableName: &t.Name}, tableWait)
	if err != nil {
		return changed, err
	}
	if err := matches(out.Table, t); err != nil {
		return changed, err
	}
	ttl, err := db.DescribeTimeToLive(ctx, &dynamodb.DescribeTimeToLiveInput{TableName: &t.Name})
	if err != nil {
		return changed, err
	}
	if d := ttl.TimeToLiveDescription; d != nil && d.TimeToLiveStatus == ddbtypes.TimeToLiveStatusEnabled &&
		d.AttributeName != nil && *d.AttributeName == t.TTLAttribute {
		return changed, nil
	}
	_, err = db.UpdateTimeToLive(ctx, &dynamodb.UpdateTimeToLiveInput{
		TableName: &t.Name,
		TimeToLiveSpecification: &ddbtypes.TimeToLiveSpecification{
			AttributeName: aws.String(t.TTLAttribute), Enabled: aws.Bool(true),
		},
	})
	return true, err
}

// createTable reports false when another run created the table first.
func createTable(ctx context.Context, db *dynamodb.Client, t defs.Table) (bool, error) {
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
	_, err := db.CreateTable(ctx, in)
	var inUse *ddbtypes.ResourceInUseException
	if errors.As(err, &inUse) {
		return false, nil
	}
	return err == nil, err
}

// matches reports how an existing table differs from t in what only
// recreating it can change.
func matches(got *ddbtypes.TableDescription, t defs.Table) error {
	var problems []string
	if s := got.StreamSpecification; s == nil || s.StreamEnabled == nil || !*s.StreamEnabled || string(s.StreamViewType) != t.StreamView {
		problems = append(problems, "its stream is not "+t.StreamView)
	}
	have := map[string]bool{}
	for _, ix := range got.GlobalSecondaryIndexes {
		if ix.IndexName != nil {
			have[*ix.IndexName] = true
		}
	}
	for _, ix := range t.Indexes {
		if !have[ix.Name] {
			problems = append(problems, "it has no index "+ix.Name)
		}
	}
	if len(problems) > 0 {
		return fmt.Errorf("the existing table differs from internal/infra/defs (%s); remove the stack and start a new one", strings.Join(problems, ", "))
	}
	return nil
}

func keySchema(partition, sort string) []ddbtypes.KeySchemaElement {
	return []ddbtypes.KeySchemaElement{
		{AttributeName: aws.String(partition), KeyType: ddbtypes.KeyTypeHash},
		{AttributeName: aws.String(sort), KeyType: ddbtypes.KeyTypeRange},
	}
}

// queue creates d if it doesn't exist, and otherwise sets any attribute
// that differs from d. It reports whether it changed anything.
func queue(ctx context.Context, q *sqs.Client, d defs.Queue) (bool, error) {
	attrs, err := queueAttributes(ctx, q, d)
	if err != nil {
		return false, err
	}
	u, err := q.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{QueueName: &d.Name})
	if isQueueMissing(err) {
		_, err = q.CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: &d.Name, Attributes: attrs})
		return err == nil, err
	}
	if err != nil {
		return false, err
	}
	got, err := q.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{
		QueueUrl: u.QueueUrl, AttributeNames: []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameAll},
	})
	if err != nil {
		return false, err
	}
	fifo := string(sqstypes.QueueAttributeNameFifoQueue)
	if (got.Attributes[fifo] == "true") != d.FIFO {
		return false, fmt.Errorf("the existing queue's FIFO setting differs from internal/infra/defs; remove the stack and start a new one")
	}
	delete(attrs, fifo)
	// ElasticMQ accepts but doesn't report the high-throughput attributes
	// (docs/local-limitations.md), so they can't be compared.
	delete(attrs, string(sqstypes.QueueAttributeNameDeduplicationScope))
	delete(attrs, string(sqstypes.QueueAttributeNameFifoThroughputLimit))
	differ := map[string]string{}
	for k, v := range attrs {
		if !sameAttribute(k, got.Attributes[k], v) {
			differ[k] = v
		}
	}
	if len(differ) == 0 {
		return false, nil
	}
	_, err = q.SetQueueAttributes(ctx, &sqs.SetQueueAttributesInput{QueueUrl: u.QueueUrl, Attributes: differ})
	return err == nil, err
}

// queueAttributes returns the attributes d asks for.
func queueAttributes(ctx context.Context, q *sqs.Client, d defs.Queue) (map[string]string, error) {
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
			return nil, fmt.Errorf("dead-letter queue %s: %w", d.DeadLetter, err)
		}
		policy, err := json.Marshal(redrivePolicy{Target: arn, MaxReceives: d.MaxReceives})
		if err != nil {
			return nil, err
		}
		attrs[string(sqstypes.QueueAttributeNameRedrivePolicy)] = string(policy)
	}
	return attrs, nil
}

type redrivePolicy struct {
	Target      string `json:"deadLetterTargetArn"`
	MaxReceives int    `json:"maxReceiveCount"`
}

// sameAttribute compares a queue attribute's value; a redrive policy is
// compared as JSON, because SQS may write maxReceiveCount as a number or
// a string.
func sameAttribute(name, got, want string) bool {
	if name != string(sqstypes.QueueAttributeNameRedrivePolicy) {
		return got == want
	}
	var g, w struct {
		Target      string      `json:"deadLetterTargetArn"`
		MaxReceives json.Number `json:"maxReceiveCount"`
	}
	return json.Unmarshal([]byte(got), &g) == nil && json.Unmarshal([]byte(want), &w) == nil &&
		g.Target == w.Target && g.MaxReceives.String() == w.MaxReceives.String()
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

// bucket creates b when HeadBucket finds no such bucket. It doesn't rely
// on CreateBucket's answer alone: in us-east-1 S3 answers 200 to a
// CreateBucket of a bucket the caller already owns, and Moto does too
// (https://docs.aws.amazon.com/AmazonS3/latest/API/API_CreateBucket.html).
func bucket(ctx context.Context, c *s3.Client, b defs.Bucket) (bool, error) {
	_, err := c.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: &b.Name})
	var missing *s3types.NotFound
	switch {
	case err == nil:
		return false, expire(ctx, c, b)
	case !errors.As(err, &missing):
		return false, err
	}
	_, err = c.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: &b.Name})
	// BucketAlreadyExists means another account owns the name, which on
	// AWS is a failure; only BucketAlreadyOwnedByYou means it is ours,
	// made since the HeadBucket.
	var owned *s3types.BucketAlreadyOwnedByYou
	made := err == nil
	if !made && !errors.As(err, &owned) {
		return false, err
	}
	return made, expire(ctx, c, b)
}

// LifecycleAPI is what provisioning calls to set a bucket's lifecycle.
type LifecycleAPI interface {
	PutBucketLifecycleConfiguration(ctx context.Context, in *s3.PutBucketLifecycleConfigurationInput, opts ...func(*s3.Options)) (*s3.PutBucketLifecycleConfigurationOutput, error)
}

// expire sets b's lifecycle rules, replacing any. An S3 that doesn't
// implement lifecycle configuration, as the local stack's versitygw
// doesn't, keeps every object.
func expire(ctx context.Context, c LifecycleAPI, b defs.Bucket) error {
	rules := lifecycle(b)
	if len(rules) == 0 {
		return nil
	}
	_, err := c.PutBucketLifecycleConfiguration(ctx, &s3.PutBucketLifecycleConfigurationInput{
		Bucket: &b.Name, LifecycleConfiguration: &s3types.BucketLifecycleConfiguration{Rules: rules},
	})
	var api smithy.APIError
	if errors.As(err, &api) && api.ErrorCode() == "NotImplemented" {
		return nil
	}
	return err
}

// lifecycle returns b's lifecycle rules as S3 takes them.
func lifecycle(b defs.Bucket) []s3types.LifecycleRule {
	var rules []s3types.LifecycleRule
	for _, e := range b.Expiry {
		filter := &s3types.LifecycleRuleFilter{Prefix: aws.String(e.Prefix)}
		if e.TagKey != "" {
			filter = &s3types.LifecycleRuleFilter{Tag: &s3types.Tag{Key: aws.String(e.TagKey), Value: aws.String(e.TagValue)}}
		}
		rules = append(rules, s3types.LifecycleRule{
			ID: aws.String(e.ID), Status: s3types.ExpirationStatusEnabled, Filter: filter,
			Expiration: &s3types.LifecycleExpiration{Days: aws.Int32(int32(e.Days))},
		})
	}
	if b.AbortUploadsAfter > 0 {
		rules = append(rules, s3types.LifecycleRule{
			ID: aws.String("abort-incomplete-uploads"), Status: s3types.ExpirationStatusEnabled,
			Filter:                         &s3types.LifecycleRuleFilter{Prefix: aws.String("")},
			AbortIncompleteMultipartUpload: &s3types.AbortIncompleteMultipartUpload{DaysAfterInitiation: aws.Int32(int32(b.AbortUploadsAfter))},
		})
	}
	return rules
}
