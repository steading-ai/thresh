package items

import "github.com/steading-ai/thresh/internal/store"

// The keys of the guards that keep configuration names unique.
var (
	ClusterNameKey  = clusterNameKey
	QueueKeyKey     = queueKeyKey
	PipelineSlugKey = pipelineSlugKey
)

// NameGuard is an item keyed K, for checking a key's shape.
type NameGuard struct{ K store.Key }

// Key implements Keyed.
func (g NameGuard) Key() store.Key { return g.K }
