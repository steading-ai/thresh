package items

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"

	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/store"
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
	// Tag replaces an object's tags with the one tag name=value.
	Tag(ctx context.Context, key, name, value string) error
}

// ErrNoBlobs means a graph is too large for its item, or kept in the
// bucket, and the store was given no bucket.
var ErrNoBlobs = errors.New("items: a graph past its item's limit needs a bucket, and none is configured")

// GraphObjectKey is where buildID's graph, as JSON with the SHA-256 sum
// sum, written for its graph item's version, is kept in the bucket: under
// graphs/, outside every prefix a job's session reaches
// (docs/security.md "Workload identity"). The key names the content, so
// a write that lost its race never changes an object an item names, and
// the version, which one write at most takes, so once the item is past
// it, no item will ever name the object again (retireGraph).
func GraphObjectKey(buildID string, version state.Version, sum [sha256.Size]byte) string {
	return "graphs/" + buildID + "/" + N10(uint64(version)) + "-" + hex.EncodeToString(sum[:]) + ".json"
}

// setGraph sets g's graph to graph, or, when graph and g's node records,
// records bytes of JSON, would together pass GraphInline, puts graph in
// blobs and sets its key. Records past MaxGraphRecords are
// ErrGraphTooLarge, and nothing is put.
func (g *BuildGraph) setGraph(ctx context.Context, blobs Blobs, graph []byte, records int) error {
	g.Graph, g.GraphKey = "", ""
	if !spills(graph, records) {
		g.Graph = string(graph)
		return nil
	}
	if records > MaxGraphRecords {
		return fmt.Errorf("%w: %w", ErrGraphTooLarge, &build.Unsupported{Path: "steps", Reason: fmt.Sprintf("the build's graph would take %d bytes of node records; Thresh stores at most %d", records, MaxGraphRecords)})
	}
	if blobs == nil {
		return fmt.Errorf("%w: %w", ErrNoBlobs, &build.Unsupported{Path: "steps", Reason: noBlobs(graph, records)})
	}
	key := GraphObjectKey(g.BuildID, g.Version, sha256.Sum256(graph))
	if err := blobs.Put(ctx, key, graph); err != nil {
		return fmt.Errorf("build %s: graph: %w", g.BuildID, err)
	}
	g.GraphKey = key
	return nil
}

// noBlobs is why a graph of graph and records bytes is refused with no
// bucket.
func noBlobs(graph []byte, records int) string {
	return fmt.Sprintf("the build's graph would take %d bytes; with no store bucket Thresh stores at most %d", len(graph)+records, GraphInline)
}

// spills is whether a graph and records bytes of node records, as JSON,
// pass GraphInline together, so the graph goes in the bucket.
func spills(graph []byte, records int) bool { return len(graph)+records > GraphInline }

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

// retireGraph tags the graph object at key for defs.RetiredGraphs to
// expire. A failure leaves the object, which costs its storage and
// nothing else, so it is logged rather than returned: the write it
// follows has its own outcome.
func retireGraph(ctx context.Context, blobs Blobs, key string) {
	if blobs == nil || key == "" {
		return
	}
	if err := blobs.Tag(ctx, key, defs.RetiredGraphs.TagKey, defs.RetiredGraphs.TagValue); err != nil {
		slog.WarnContext(ctx, "a retired build graph is kept: tagging it for expiry failed", "key", key, "error", err)
	}
}

// retireLost retires key, the object a write of buildID's graph item at
// version put before its transaction failed, once the item is at that
// version or past it and names another object: the version is taken, so
// no write will name key. Otherwise, as when the item is behind or can't
// be read, it leaves the object, since a write may yet name it.
func retireLost(ctx context.Context, t *store.Table, blobs Blobs, buildID string, version state.Version, key string) {
	if blobs == nil || key == "" {
		return
	}
	gi, err := buildGet[BuildGraph](ctx, t, BuildGraphKey(buildID))
	if err != nil || gi.Version < version || gi.GraphKey == key {
		return
	}
	retireGraph(ctx, blobs, key)
}
