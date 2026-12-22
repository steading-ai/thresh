package defs

import (
	"encoding/json"
	"strconv"
)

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
	// FilterSortKeys, when set, are the sort keys whose records reach the
	// function, and FilterPartitionKeys the partition keys whose records
	// also do; the mapping drops the rest, and every removal, whose record
	// has no new image (FilterCriteria).
	FilterSortKeys      []string
	FilterPartitionKeys []string
}

// FilterCriteria returns the mapping's filter as the patterns of
// CreateEventSourceMapping's FilterCriteria, any of which a record passes
// by matching: one for a sort key in FilterSortKeys and one for a
// partition key in FilterPartitionKeys. Each matches the key in the
// record's new image, which a removal's record lacks, so no removal,
// a TTL deletion included, passes
// (https://docs.aws.amazon.com/lambda/latest/dg/with-ddb-filtering.html).
// It is empty when there is no filter.
func (m EventSourceMapping) FilterCriteria() []string {
	var out []string
	for _, f := range []struct {
		key    string
		values []string
	}{{"sk", m.FilterSortKeys}, {"pk", m.FilterPartitionKeys}} {
		if len(f.values) == 0 {
			continue
		}
		pattern := map[string]any{"dynamodb": map[string]any{"NewImage": map[string]any{f.key: map[string]any{"S": f.values}}}}
		b, _ := json.Marshal(pattern)
		out = append(out, string(b))
	}
	return out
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
	// CONFIG is the organization's configuration, whose spending limit
	// rising schedules waiting queues.
	FilterSortKeys: []string{"BUILD", "JOB", "ENV", "AGENT", "PIPELINE", "QUEUE", "UPLOAD", "CONFIG"},
	// The global environment counter, whose limit rising schedules waiting
	// queues, and the activity shards, whose changes arm and disarm the
	// reconciler; the other counters share their sort key.
	FilterPartitionKeys: append([]string{"CAPACITY#GLOBAL"}, activityPartitions()...),
}

// activityPartitions are the partition keys of the activity shards,
// ACTIVITY#0 to ACTIVITY#15 (docs/data-model.md).
func activityPartitions() []string {
	out := make([]string, ActivityShards)
	for n := range out {
		out[n] = "ACTIVITY#" + strconv.Itoa(n)
	}
	return out
}

// ActivityShards is how many counter shards count the builds and
// environments that haven't ended.
const ActivityShards = 16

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
	// MaximumConcurrency caps the function's concurrent invocations from
	// the queue, 2 to 1000; zero for no cap
	// (https://docs.aws.amazon.com/lambda/latest/dg/services-sqs-scaling.html).
	MaximumConcurrency int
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

// SchedulingDeadLetters feeds the scheduling queue's dead letters to the
// scheduler, which sends each activity check again and drops the rest
// (docs/adr/0003-events-and-deadlines.md, "Scheduling serialization").
var SchedulingDeadLetters = QueueMapping{
	Function:                "scheduler",
	Queue:                   SchedulingDLQ.Name,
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

// EC2EventsQueue feeds EC2's events to the reactor, up to 10 at a time;
// one that fails is the only one delivered again.
var EC2EventsQueue = QueueMapping{
	Function:                "reactor",
	Queue:                   EC2Events.Name,
	BatchSize:               10,
	ReportBatchItemFailures: true,
}

// EventLogQueue feeds published build and job changes to the reactor's
// event-log writer, up to 10 at a time, which one transaction appends.
// Lambda invokes the function with one batch of a message group at a
// time, so each pipeline has one writer, and at most MaximumConcurrency
// pipelines are written at once (docs/adr/0003-events-and-deadlines.md
// "Event history").
var EventLogQueue = QueueMapping{
	Function:                "reactor",
	Queue:                   Events.Name,
	BatchSize:               10,
	ReportBatchItemFailures: true,
	// Few, since the writers share the reactor's reserved concurrency
	// with its stream mapping (docs/capacity.md, "Bottlenecks").
	MaximumConcurrency: 5,
}

// StreamMappings are every event-source mapping that reads the table's
// stream.
var StreamMappings = []EventSourceMapping{ReactorStream}

// QueueMappings are every event-source mapping that reads a queue.
var QueueMappings = []QueueMapping{SchedulingQueue, SchedulingDeadLetters, TimersQueue, LogCompactionQueue, EC2EventsQueue, EventLogQueue}
