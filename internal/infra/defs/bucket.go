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
	// JobReached is set for a bucket jobs reach with their workload
	// identity's STS sessions. The local stack keeps such a bucket in
	// Moto, which accepts the sessions it issues, rather than in
	// versitygw, which can't (docs/local-limitations.md).
	JobReached bool
}

// Expiry is a lifecycle rule expiring objects a number of whole days
// after each was created: those that carry the tag, those under Prefix,
// or every object when both are empty
// (https://docs.aws.amazon.com/AmazonS3/latest/userguide/intro-lifecycle-rules.html).
// A rule whose Setting is named takes its days from that deployment
// setting, with Days its default.
type Expiry struct {
	ID       string
	TagKey   string
	TagValue string
	Prefix   string
	Days     int
	Setting  string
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

// RetiredGraphs expires the build graph objects under graphs/ that no
// graph item names or ever will: the one a graph item named before a
// write replaced it, and one a write that lost its race put
// (internal/store/items, GraphObjectKey). A day leaves a reader that read
// the item before the write time to fetch the object it named.
var RetiredGraphs = Expiry{ID: "retired-graphs", TagKey: "thresh-object", TagValue: "graph-retired", Days: 1}

// Artifacts expires the objects of artifacts uploaded to Thresh's
// storage, all under artifacts/ (internal/domain/artifact, Key), a
// deployment-wide number of days after each was created, as Buildkite's
// artifact retention does
// (https://buildkite.com/docs/pipelines/configure/artifact-retention).
// The functions that read artifacts take the same days, so an artifact
// reads as expired before its object can be gone: its record is created
// before its upload, and S3 rounds an expiry up to the next midnight UTC.
var Artifacts = Expiry{ID: "artifacts", Prefix: "artifacts/", Days: 30, Setting: "artifact_retention_days"}

// Store holds job logs, artifacts and caches, under the per-job prefixes
// docs/security.md scopes credentials to.
// A compactor killed by its timeout, and an artifact whose agent never
// reports its state, leave a multipart upload's parts, which S3 bills
// until they are aborted; the rule aborts them once no compaction could
// still complete them, long after an artifact's part URLs have expired.
var Store = Bucket{Name: "thresh", Expiry: []Expiry{LogChunks, RetiredGraphs, Artifacts}, AbortUploadsAfter: 2}

// CacheBlobs expires the cache's archives a retention after each was last
// written. The agent rewrites an archive it restores by an exact hit, by
// copying it onto itself, so one in use lives on; an entry whose archive
// expired is expired by the next restore that misses it
// (docs/specs/013-cache.md "Blob store transfers"). An archive is
// written before its entry is committed, up to
// internal/domain/cache.UploadLifetime before, and the agent skips
// rewriting one written in the last 12 hours, so its days are the
// entries' retention, internal/domain/cache.DefaultRetention, and that
// lifetime more.
var CacheBlobs = Expiry{ID: "cache-blobs", Days: 8}

// Cache holds the cache's archives, each named by its digest under its
// pipeline's ID, the prefix a job's session reaches
// (docs/security.md "Workload identity"). The agent uploads them itself.
var Cache = Bucket{Name: "thresh-cache", Expiry: []Expiry{CacheBlobs}, AbortUploadsAfter: 1, JobReached: true}

// Buckets lists every bucket.
var Buckets = []Bucket{Store, Cache}
