package defs

// Bucket describes an S3 bucket. Name is the logical name; a deployment
// may qualify it to make it globally unique.
type Bucket struct {
	Name string
}

// Store holds job logs, artifacts and caches, under the per-job prefixes
// docs/security.md scopes credentials to.
var Store = Bucket{Name: "thresh"}

// Buckets lists every bucket.
var Buckets = []Bucket{Store}
