package items

import (
	"context"
	"time"

	"github.com/steading-ai/thresh/internal/domain/state"

	"github.com/steading-ai/thresh/internal/store"
)

// RecordTimes is recordTimes.
var RecordTimes = recordTimes

// The keys of the guards that keep configuration names unique.
var (
	ClusterNameKey  = clusterNameKey
	PipelineSlugKey = pipelineSlugKey
)

// NameGuard is an item keyed K, for checking a key's shape.
type NameGuard struct{ K store.Key }

// Key implements Keyed.
func (g NameGuard) Key() store.Key { return g.K }

// UploadsBeforeCommit is Uploads on t that runs f in ApplyUpload after it
// writes the jobs and before it commits them.
func UploadsBeforeCommit(t *store.Table, f func(context.Context) error) Uploads {
	return Uploads{Table: t, beforeCommit: f}
}

// SetGraph sets g's graph as Submissions and Uploads do: in g, or in
// blobs when it and records bytes of node records pass GraphInline.
func (g *BuildGraph) SetGraph(ctx context.Context, blobs Blobs, graph []byte, records int) error {
	return g.setGraph(ctx, blobs, graph, records)
}

// Created is the creation time j's deadlines counted from creation add
// their duration to (created).
func (j Job) Created() (map[state.TimerKind]time.Time, error) { return j.created() }

// The backoff of transactions on the capacity counters.
var (
	CapacityWait    = capacityWait
	CapacityDelay   = capacityDelay
	CapacityRetries = capacityRetries
)
