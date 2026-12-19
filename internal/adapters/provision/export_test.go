package provision

// Table and Queue expose the per-resource steps, so specs can provision
// throwaway resources instead of changing the stack's own.
var (
	Table          = table
	CheckTableWith = checkTable
	Queue          = queue
	// Expire and Lifecycle expose the bucket's lifecycle step and rules.
	Expire    = expire
	Lifecycle = lifecycle
)
