package defs

// Table describes a DynamoDB table: its keys, stream, TTL attribute and
// global secondary indexes. Every key attribute is a string.
type Table struct {
	Name         string
	PartitionKey string
	SortKey      string
	// StreamView is the stream's view type.
	StreamView string
	// TTLAttribute holds an item's expiry, in epoch seconds.
	TTLAttribute string
	Indexes      []Index
}

// Index is a global secondary index with ALL projection.
type Index struct {
	Name         string
	PartitionKey string
	SortKey      string
}

// ItemKey is the key shape of one item type, as docs/data-model.md writes
// it: literal text with placeholders in angle brackets.
type ItemKey struct {
	Item         string
	PartitionKey string
	SortKey      string
}

// Thresh is the system-of-record table (docs/adr/0001-dynamodb-system-of-record.md).
var Thresh = Table{
	Name:         "thresh",
	PartitionKey: "pk",
	SortKey:      "sk",
	StreamView:   "NEW_AND_OLD_IMAGES",
	TTLAttribute: "expires_at",
	Indexes: []Index{
		{Name: "by_parent", PartitionKey: "parent_pk", SortKey: "parent_sk"},
		{Name: "runnable", PartitionKey: "runnable_pk", SortKey: "runnable_sk"},
		{Name: "runnable_pipeline", PartitionKey: "runnable_ppk", SortKey: "runnable_sk"},
		{Name: "limited", PartitionKey: "limited_pk", SortKey: "limited_sk"},
		{Name: "runnable_age", PartitionKey: "runnable_pk", SortKey: "runnable_at"},
		{Name: "due", PartitionKey: "due_pk", SortKey: "next_due"},
		{Name: "live_envs", PartitionKey: "live_pk", SortKey: "reconciled_at"},
	},
}

// Items lists every item type's key shape, in docs/data-model.md's order.
// The document's rows marked "not an item" (limits and timer epochs, which
// are attributes of other items) have no entry.
var Items = []ItemKey{
	{"organization config", "ORG", "CONFIG"},
	{"cluster", "CLUSTER#<clusterID>", "CLUSTER"},
	{"cluster name", "ORG", "CLUSTERNAME#<name>"},
	{"queue", "QUEUE#<queueID>", "QUEUE"},
	{"queue key", "CLUSTER#<clusterID>", "QUEUEKEY#<key>"},
	{"pipeline", "PIPELINE#<pipelineID>", "PIPELINE"},
	{"pipeline slug", "ORG", "PIPELINESLUG#<slug>"},
	{"capacity counter", "CAPACITY#<scope>", "COUNTER"},
	{"fair share", "SHARE#<queueID>", "PIPELINE#<pipelineID>"},
	{"executing counter", "EXECUTING#<scope>", "COUNTER"},
	{"concurrency group", "CONCURRENCY#<group>", "COUNTER"},
	{"activity shard", "ACTIVITY#<0-15>", "COUNTER"},
	{"build", "BUILD#<buildID>", "BUILD"},
	{"step", "BUILD#<buildID>", "STEP#<stepID>"},
	{"build graph", "BUILD#<buildID>", "GRAPH"},
	{"job", "JOB#<jobID>", "JOB"},
	{"captured error", "JOB#<jobID>", "ERROR#<idempotency key>"},
	{"unplaced job", "CLUSTER#<clusterID>", "UNPLACED#<jobID>"},
	{"pipeline schedule", "SCHEDULE#<pipelineID>", "ID#<scheduleID>"},
	{"secret record", "SECRET#<kind>#<scopeID>", "KEY#<key>"},
	{"environment", "ENV#<envID>", "ENV"},
	{"agent registration", "AGENT#<agentID>", "AGENT"},
	{"credential", "CRED#<sha256 of token>", "CRED"},
	{"credential reference", "ENV#<envID>", "CRED#<kind>#<sha256 of token>"},
	{"live agent token", "ENV#<envID>", "LIVE#agent"},
	{"native API token", "TOKEN#<tokenID>", "TOKEN"},
	{"log", "LOG#<jobID>", "LOG"},
	{"log chunk", "LOG#<jobID>", "CHUNK#<n10 sequence>"},
	{"log order marker", "LOG#<jobID>", "UNORDERED"},
	{"event log", "EVENTS#<pipelineID>", "LAST"},
	{"event", "EVENTS#<pipelineID>", "EVENT#<n10 sequence>"},
	{"event key", "EVENTS#<pipelineID>", "KEY#<kind>#<subjectID>#<version>"},
	{"artifact", "BUILD#<buildID>", "ARTIFACT#<artifactID>"},
	{"artifact batch", "BUILD#<buildID>", "ARTIFACTBATCH#<batchID>"},
	{"meta-data entry", "BUILD#<buildID>", "META#<key>"},
	{"annotation", "BUILD#<buildID>", "ANNOTATION#<scope>#<context>"},
	{"annotation body part", "BUILD#<buildID>", "ANNOTATIONPART#<n>#<scope>#<context>"},
	{"cache entry", "CACHE#<clusterID>#<registry>#<pipelineID>", "ENTRY#<paths hash>#<value hash>/…/"},
	{"cache upload", "CACHEUPLOAD#<uploadID>", "CACHEUPLOAD"},
	{"pipeline upload", "UPLOAD#<jobID>#<uuid>", "UPLOAD"},
	{"idempotency receipt", "RECEIPT#<principal>#<key>", "RECEIPT"},
	{"spending ledger", "SPEND#<yyyy-mm>", "LEDGER"},
	{"spending reservation", "SPEND#<yyyy-mm>", "RESERVATION#<envID>"},
}
