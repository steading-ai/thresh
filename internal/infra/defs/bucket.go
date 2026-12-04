package defs

// Bucket describes an S3 bucket. Name is the logical name; a deployment
// may qualify it to make it globally unique.
type Bucket struct {
	Name string
	// Expiry lists the bucket's lifecycle rules that expire objects.
	Expiry []Expiry
	// AbortUploadsAfter is the days after which a lifecycle rule aborts a
	// multipart upload never completed, and removes its parts; 0 for no
	// such rule.
	AbortUploadsAfter int
}

// Expiry is a lifecycle rule expiring the objects that carry a tag, a
// number of whole days after each was created
// (https://docs.aws.amazon.com/AmazonS3/latest/userguide/intro-lifecycle-rules.html).
type Expiry struct {
	ID       string
	TagKey   string
	TagValue string
	Days     int
}

// Tagging is the rule's tag as PutObject's Tagging header takes it.
func (e Expiry) Tagging() string { return e.TagKey + "=" + e.TagValue }

// MaxJobRuntime is the longest a job may run, in hours: an environment's
// lifetime may be at most this, and log chunks outlive it by the
// compactor's window (docs/adr/0008-log-storage.md "Write").
const MaxJobRuntime = 4

// MaxJobTimeout is the longest job timeout, in minutes, an operator may
// set: a job's environment lives at most MaxJobRuntime from its request,
// so the timeout leaves it a quarter of an hour for provisioning, the
// acquire and the termination grace, and a job that runs past its timeout
// ends timed out rather than lost with its environment.
const MaxJobTimeout = MaxJobRuntime*60 - 15

// CompactorWindow is how long past MaxJobRuntime a log's chunks are kept
// for its compaction, in hours.
const CompactorWindow = 48

// LogChunks expires the objects holding large chunks of job logs, and any
// a retried upload orphaned, once their items have: MaxJobRuntime and
// CompactorWindow rounded up to whole days. Chunk keys hold the job ID
// before chunks/, which a prefix filter can't skip, so the rule matches a
// tag the chunk's upload sets.
var LogChunks = Expiry{
	ID: "log-chunks", TagKey: "thresh-object", TagValue: "log-chunk",
	Days: (MaxJobRuntime + CompactorWindow + 23) / 24,
}

// Store holds job logs, artifacts and caches, under the per-job prefixes
// docs/security.md scopes credentials to.
// A compactor killed by its timeout, and an artifact whose agent never
// reports its state, leave a multipart upload's parts, which S3 bills
// until they are aborted; the rule aborts them once no compaction could
// still complete them, long after an artifact's part URLs have expired.
var Store = Bucket{Name: "thresh", Expiry: []Expiry{LogChunks}, AbortUploadsAfter: 2}

// Buckets lists every bucket.
var Buckets = []Bucket{Store}
