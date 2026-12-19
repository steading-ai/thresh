// Package store is the only caller of DynamoDB. The command wiring imports
// it and hands it to the domain through interfaces the domain declares:
// the domain imports neither it nor the AWS SDK it carries.
package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/steading-ai/thresh/internal/infra/defs"
)

// API is the part of the DynamoDB client the store calls, so specs can
// inject one.
type API interface {
	GetItem(ctx context.Context, in *dynamodb.GetItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error)
	PutItem(ctx context.Context, in *dynamodb.PutItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error)
	UpdateItem(ctx context.Context, in *dynamodb.UpdateItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error)
	TransactWriteItems(ctx context.Context, in *dynamodb.TransactWriteItemsInput, opts ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error)
	Query(ctx context.Context, in *dynamodb.QueryInput, opts ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error)
	Scan(ctx context.Context, in *dynamodb.ScanInput, opts ...func(*dynamodb.Options)) (*dynamodb.ScanOutput, error)
	BatchGetItem(ctx context.Context, in *dynamodb.BatchGetItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.BatchGetItemOutput, error)
}

// Item is one item's attributes.
type Item = map[string]types.AttributeValue

// Key is an item's primary key, as docs/data-model.md lays out.
type Key struct {
	PK, SK string
}

func (k Key) String() string { return k.PK + " / " + k.SK }

func (k Key) attributes() Item {
	return Item{
		defs.Thresh.PartitionKey: &types.AttributeValueMemberS{Value: k.PK},
		defs.Thresh.SortKey:      &types.AttributeValueMemberS{Value: k.SK},
	}
}

// KeyOf reads an item's key, or reports that it lacks one.
func KeyOf(it Item) (Key, error) {
	pk, ok1 := it[defs.Thresh.PartitionKey].(*types.AttributeValueMemberS)
	sk, ok2 := it[defs.Thresh.SortKey].(*types.AttributeValueMemberS)
	if !ok1 || !ok2 {
		return Key{}, ErrNoKey
	}
	return Key{pk.Value, sk.Value}, nil
}

var (
	// ErrNotFound reports an item that doesn't exist.
	ErrNotFound = errors.New("store: no such item")
	// ErrExists reports a create whose item already exists.
	ErrExists = errors.New("store: item already exists")
	// ErrNoKey reports an item without string pk and sk attributes.
	ErrNoKey = errors.New("store: item has no pk and sk")
)

// Table is the system-of-record table (docs/adr/0001-dynamodb-system-of-record.md).
type Table struct {
	api       API
	name      string
	deadlines Deadlines
}

// New returns the table named name, reached through api. Every call asks
// for the capacity it consumes, and counts it against the meter its
// context carries (internal/meter).
func New(api API, name string) *Table {
	return &Table{api: metered{api}, name: name}
}

// Options configures Open.
type Options struct {
	// Table is the table's name, defs.Thresh's when empty.
	Table string
	// Endpoint overrides DynamoDB's endpoint, such as the local stack's.
	// When empty, the SDK's configuration decides it, which includes
	// AWS_ENDPOINT_URL_DYNAMODB.
	Endpoint string
	// Deadlines are the deadlines its writers arm; none when zero.
	Deadlines Deadlines
	// API, when set, is the client the table calls in place of the one
	// Open makes from the SDK's configuration, so specs can inject one.
	API API
}

// Open returns the table o names, reached through o.API or else through
// a client of the AWS SDK's default configuration.
func Open(ctx context.Context, o Options, load ...func(*config.LoadOptions) error) (*Table, error) {
	client := o.API
	if client == nil {
		cfg, err := config.LoadDefaultConfig(ctx, load...)
		if err != nil {
			return nil, fmt.Errorf("store: load AWS configuration: %w", err)
		}
		client = dynamodb.NewFromConfig(cfg, func(opts *dynamodb.Options) {
			if o.Endpoint != "" {
				opts.BaseEndpoint = aws.String(o.Endpoint)
			}
		})
	}
	name := o.Table
	if name == "" {
		name = defs.Thresh.Name
	}
	t := New(client, name)
	t.SetDeadlines(o.Deadlines)
	return t, nil
}

// Name is the table's name.
func (t *Table) Name() string { return t.name }

// Get reads the item at key, strongly consistent when consistent is set.
func (t *Table) Get(ctx context.Context, key Key, consistent bool) (Item, error) {
	out, err := t.api.GetItem(ctx, &dynamodb.GetItemInput{
		TableName:      &t.name,
		Key:            key.attributes(),
		ConsistentRead: aws.Bool(consistent),
	})
	if err != nil {
		return nil, fmt.Errorf("store: get %s: %w", key, err)
	}
	if len(out.Item) == 0 {
		return nil, fmt.Errorf("store: get %s: %w", key, ErrNotFound)
	}
	return out.Item, nil
}

// maxBatchGet is the most keys one BatchGetItem takes
// (https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_BatchGetItem.html).
const maxBatchGet = 100

// GetMany reads the items at keys, strongly consistent when consistent is
// set, in batches, sending again the keys a batch left unprocessed. It
// returns the items that exist, in no particular order.
func (t *Table) GetMany(ctx context.Context, keys []Key, consistent bool) ([]Item, error) {
	var out []Item
	for start := 0; start < len(keys); start += maxBatchGet {
		batch := make([]map[string]types.AttributeValue, 0, maxBatchGet)
		for _, k := range keys[start:min(start+maxBatchGet, len(keys))] {
			batch = append(batch, k.attributes())
		}
		pending := map[string]types.KeysAndAttributes{t.name: {Keys: batch, ConsistentRead: aws.Bool(consistent)}}
		for backoff := 50 * time.Millisecond; len(pending) > 0; backoff = min(2*backoff, time.Second) {
			res, err := t.api.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: pending})
			if err != nil {
				return nil, fmt.Errorf("store: get %d items: %w", len(keys), err)
			}
			out = append(out, res.Responses[t.name]...)
			pending = res.UnprocessedKeys
			if len(pending) == 0 {
				continue
			}
			select {
			case <-ctx.Done():
				return nil, fmt.Errorf("store: get %d items: %w", len(keys), ctx.Err())
			case <-time.After(backoff):
			}
		}
	}
	return out, nil
}

// Create writes item, which must carry its key, only if no item has that
// key.
func (t *Table) Create(ctx context.Context, item Item) error {
	key, err := KeyOf(item)
	if err != nil {
		return err
	}
	_, err = t.api.PutItem(ctx, &dynamodb.PutItemInput{
		TableName:           &t.name,
		Item:                item,
		ConditionExpression: aws.String("attribute_not_exists(#pk)"),
		ExpressionAttributeNames: map[string]string{
			"#pk": defs.Thresh.PartitionKey,
		},
	})
	var failed *types.ConditionalCheckFailedException
	if errors.As(err, &failed) {
		return fmt.Errorf("store: create %s: %w", key, ErrExists)
	}
	if err != nil {
		return fmt.Errorf("store: create %s: %w", key, err)
	}
	return nil
}
