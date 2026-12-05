package items

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
)

// GraphInline is the largest graph, as JSON, a graph item holds itself.
// A larger one is kept in the bucket and the item holds its key, so the
// item stays under DynamoDB's 400 KB limit
// (https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/ServiceQuotas.html#limits-items).
const GraphInline = 300 << 10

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

// setGraph sets g's graph to graph, or, past GraphInline, puts graph in
// blobs and sets its key.
func (g *BuildGraph) setGraph(ctx context.Context, blobs Blobs, graph []byte) error {
	g.Graph, g.GraphKey = "", ""
	if len(graph) <= GraphInline {
		g.Graph = string(graph)
		return nil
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
