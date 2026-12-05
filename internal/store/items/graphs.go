package items

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
)

// GraphInline bounds a graph item's graph and node records together, as
// JSON: a graph they would take past it is kept in the bucket, and the
// item holds its key. The records always stay in the item, up to
// MaxGraphRecords, so the item stays under DynamoDB's 400 KB limit
// (https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/ServiceQuotas.html#limits-items)
// with room for its other attributes.
const GraphInline = 300 << 10

// MaxGraphRecords bounds what a graph item holds itself: its node records,
// and its graph when that stays in the item.
const MaxGraphRecords = 380 << 10

// ErrGraphTooLarge means a build's node records would take more than
// MaxGraphRecords.
var ErrGraphTooLarge = errors.New("items: the build's graph is too large to store")

// Blobs keeps the objects too large for their items: a build's graph past
// GraphInline. internal/adapters/blobs.Bucket implements it.
type Blobs interface {
	// Put writes an object, replacing any at key.
	Put(ctx context.Context, key string, body []byte) error
	// Get reads an object whole.
	Get(ctx context.Context, key string) ([]byte, error)
}

// ErrNoBlobs means a graph is too large for its item, or kept in the
// bucket, and the store was given no bucket.
var ErrNoBlobs = errors.New("items: a graph past its item's limit needs a bucket, and none is configured")

// GraphObjectKey is where buildID's graph, as JSON with the SHA-256 sum
// sum, is kept in the bucket: under graphs/, outside every prefix a job's
// session reaches (docs/security.md "Workload identity"). The key names
// the content, so a write that lost its race leaves an object no item
// names, and never changes one an item does.
func GraphObjectKey(buildID string, sum [sha256.Size]byte) string {
	return "graphs/" + buildID + "/" + hex.EncodeToString(sum[:]) + ".json"
}

// setGraph sets g's graph to graph, or, when graph and g's node records,
// records bytes of JSON, would together pass GraphInline, puts graph in
// blobs and sets its key. Records past MaxGraphRecords are
// ErrGraphTooLarge, and nothing is put.
func (g *BuildGraph) setGraph(ctx context.Context, blobs Blobs, graph []byte, records int) error {
	g.Graph, g.GraphKey = "", ""
	if n := len(graph) + records; n <= GraphInline {
		g.Graph = string(graph)
		return nil
	}
	if records > MaxGraphRecords {
		return fmt.Errorf("%w: build %s: %d bytes of node records; at most %d", ErrGraphTooLarge, g.BuildID, records, MaxGraphRecords)
	}
	if blobs == nil {
		return fmt.Errorf("build %s: %d bytes: %w", g.BuildID, len(graph), ErrNoBlobs)
	}
	key := GraphObjectKey(g.BuildID, sha256.Sum256(graph))
	if err := blobs.Put(ctx, key, graph); err != nil {
		return fmt.Errorf("build %s: graph: %w", g.BuildID, err)
	}
	g.GraphKey = key
	return nil
}

// graph returns g's graph as JSON, from blobs when g holds its key.
func (g BuildGraph) graph(ctx context.Context, blobs Blobs) ([]byte, error) {
	if g.GraphKey == "" {
		return []byte(g.Graph), nil
	}
	if blobs == nil {
		return nil, fmt.Errorf("build %s: %w", g.BuildID, ErrNoBlobs)
	}
	b, err := blobs.Get(ctx, g.GraphKey)
	if err != nil {
		return nil, fmt.Errorf("build %s: graph %s: %w", g.BuildID, g.GraphKey, err)
	}
	return b, nil
}
