package defs

import "encoding/json"

// EventSourceMapping is a Lambda event-source mapping from a DynamoDB
// stream to a function, with the parameters
// https://docs.aws.amazon.com/lambda/latest/api/API_CreateEventSourceMapping.html
// names.
type EventSourceMapping struct {
	// Function is the name of the function the mapping invokes.
	Function string
	// Table is the table whose stream the mapping reads.
	Table                          string
	StartingPosition               string
	BatchSize                      int
	MaximumBatchingWindowInSeconds int
	ParallelizationFactor          int
	BisectBatchOnFunctionError     bool
	// MaximumRetryAttempts is -1 for no limit.
	MaximumRetryAttempts int
	// MaximumRecordAgeInSeconds is -1 for no limit.
	MaximumRecordAgeInSeconds int
	ReportBatchItemFailures   bool
	// OnFailure is the name of the SQS queue a discarded batch's shard and
	// sequence-number range goes to.
	OnFailure string
	// FilterSortKeys, when set, are the only sort keys whose records reach
	// the function; the mapping drops the rest (FilterCriteria).
	FilterSortKeys []string
}

// FilterCriteria returns the mapping's filter as the one pattern of
// CreateEventSourceMapping's FilterCriteria: a record passes when its sort
// key is one of FilterSortKeys
// (https://docs.aws.amazon.com/lambda/latest/dg/with-ddb-filtering.html,
// "Filtering with table keys"). It is empty when there is no filter.
func (m EventSourceMapping) FilterCriteria() string {
	if len(m.FilterSortKeys) == 0 {
		return ""
	}
	pattern := map[string]any{"dynamodb": map[string]any{"Keys": map[string]any{"sk": map[string]any{"S": m.FilterSortKeys}}}}
	b, _ := json.Marshal(pattern)
	return string(b)
}

// ReactorStream feeds the table's stream to the reactor, with the settings
// docs/adr/0003-events-and-deadlines.md "Reactor" decides.
var ReactorStream = EventSourceMapping{
	Function:                       "reactor",
	Table:                          Thresh.Name,
	StartingPosition:               "TRIM_HORIZON",
	BatchSize:                      100,
	MaximumBatchingWindowInSeconds: 0,
	ParallelizationFactor:          10,
	BisectBatchOnFunctionError:     true,
	MaximumRetryAttempts:           5,
	MaximumRecordAgeInSeconds:      -1,
	ReportBatchItemFailures:        true,
	OnFailure:                      StreamRecovery.Name,
	// The sort keys of the entities the reactor handles; the rest, chunks
	// of job logs above all, never invoke it (docs/adr/0008-log-storage.md).
	FilterSortKeys: []string{"BUILD", "JOB", "ENV", "AGENT", "PIPELINE", "QUEUE"},
}

// QueueMapping is a Lambda event-source mapping from an SQS queue to a
// function, with the parameters
// https://docs.aws.amazon.com/lambda/latest/api/API_CreateEventSourceMapping.html
// names for an SQS source.
type QueueMapping struct {
	// Function is the name of the function the mapping invokes.
	Function string
	// Queue is the name of the queue the mapping reads.
	Queue                   string
	BatchSize               int
	ReportBatchItemFailures bool
}

// LogCompactionQueue feeds ended jobs' log compactions to the compactor,
// one per invocation: a compaction streams a whole log, so one at a time
// keeps each within the function's timeout
// (docs/adr/0008-log-storage.md "Compaction").
var LogCompactionQueue = QueueMapping{
	Function:                "compactor",
	Queue:                   LogCompaction.Name,
	BatchSize:               1,
	ReportBatchItemFailures: true,
}

// SchedulingQueue feeds "schedule queue Q" messages to the scheduler, up
// to 10 at a time, the most one ReceiveMessage returns: a batch's
// messages for one queue run one pass
// (docs/adr/0003-events-and-deadlines.md, "Scheduling serialization").
var SchedulingQueue = QueueMapping{
	Function:                "scheduler",
	Queue:                   Scheduling.Name,
	BatchSize:               10,
	ReportBatchItemFailures: true,
}

// TimersQueue feeds fired deadlines to the timers function, up to 10 at a
// time, the most one ReceiveMessage returns; each is applied on its own,
// and one that fails is the only one delivered again
// (docs/adr/0003-events-and-deadlines.md, "Timers").
var TimersQueue = QueueMapping{
	Function:                "timers",
	Queue:                   Timers.Name,
	BatchSize:               10,
	ReportBatchItemFailures: true,
}
