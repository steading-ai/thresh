package defs

// Queue describes an SQS queue. A FIFO queue's name ends in ".fifo".
type Queue struct {
	Name string
	FIFO bool
	// HighThroughput sets DeduplicationScope=messageGroup and
	// FifoThroughputLimit=perMessageGroupId on a FIFO queue.
	HighThroughput bool
	// VisibilityTimeout is in seconds; zero keeps SQS's default,
	// DefaultVisibilityTimeout.
	VisibilityTimeout int
	// DeadLetter names the queue that receives a message after
	// MaxReceives receives; empty for none.
	DeadLetter  string
	MaxReceives int
}

// The queues of docs/adr/0003-events-and-deadlines.md.
var (
	// SchedulingDLQ holds scheduling and activity-check messages that
	// failed five times, which SchedulingDeadLetters hands the scheduler,
	// so its visibility timeout is the scheduling queue's.
	SchedulingDLQ = Queue{Name: "thresh-scheduling-dlq.fifo", FIFO: true, VisibilityTimeout: 6 * SchedulerTimeout}
	// Scheduling carries "schedule queue Q" and activity checks, one
	// message group per queue. Its visibility timeout is six times the
	// scheduler's timeout, as Lambda recommends for an SQS source.
	Scheduling = Queue{
		Name: "thresh-scheduling.fifo", FIFO: true, HighThroughput: true,
		VisibilityTimeout: 6 * SchedulerTimeout,
		DeadLetter:        SchedulingDLQ.Name, MaxReceives: 5,
	}
	// Timers carries fired deadlines: those armed with SQS DelaySeconds,
	// and the Scheduler schedules that target it.
	Timers = Queue{Name: "thresh-timers"}
	// StreamRecovery receives the shard and sequence-number range of a
	// stream batch the reactor discarded.
	StreamRecovery = Queue{Name: "thresh-stream-recovery"}
	// LogCompactionDLQ holds compactions that failed five times; its
	// depth alarms, since a log not compacted before its chunks expire
	// is lost (docs/adr/0008-log-storage.md "Consequences").
	LogCompactionDLQ = Queue{Name: "thresh-log-compaction-dlq"}
	// LogCompaction carries an ended job's log compaction, each sent with
	// a delay of EdgeTimeout so every chunk the edge accepted is stored
	// first (docs/adr/0008-log-storage.md "Compaction").
	// Its visibility timeout is six times the compactor's timeout, as
	// Lambda recommends for an SQS source.
	LogCompaction = Queue{
		Name: "thresh-log-compaction", VisibilityTimeout: 6 * CompactorTimeout,
		DeadLetter: LogCompactionDLQ.Name, MaxReceives: 5,
	}
	// EC2EventsDLQ holds EC2's events the reactor failed to report five
	// times.
	EC2EventsDLQ = Queue{Name: "thresh-ec2-events-dlq"}
	// EC2Events carries EC2's instance state changes and Spot interruption
	// warnings, which an EventBridge rule sends it, to the reactor, which
	// reports them on the EC2 backend's environments; one it fails to
	// report is delivered again. Its visibility timeout is six times the
	// reactor's timeout, as Lambda recommends for an SQS source.
	EC2Events = Queue{
		Name: "thresh-ec2-events", VisibilityTimeout: 6 * DefaultFunctionTimeout,
		DeadLetter: EC2EventsDLQ.Name, MaxReceives: 5,
	}
	// EventsDLQ holds build and job changes the event-log writer failed
	// to append ten times; its depth alarms, since WatchEvents never sees
	// them.
	EventsDLQ = Queue{Name: "thresh-events-dlq.fifo", FIFO: true, VisibilityTimeout: 180}
	// Events carries each build and job change the reactor publishes to
	// its pipeline's event log, one message group per pipeline, so each
	// pipeline has one writer (docs/adr/0003-events-and-deadlines.md
	// "Event history"). Its visibility timeout is six times the reactor's
	// timeout, as Lambda recommends for an SQS source.
	Events = Queue{
		Name: "thresh-events.fifo", FIFO: true, HighThroughput: true,
		VisibilityTimeout: 6 * DefaultFunctionTimeout,
		DeadLetter:        EventsDLQ.Name, MaxReceives: 10,
	}
)

// DefaultVisibilityTimeout is SQS's visibility timeout, in seconds, for a
// queue that sets none
// (https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-visibility-timeout.html).
const DefaultVisibilityTimeout = 30

// Queues lists every queue, each dead-letter queue before the queues that
// use it, so they can be created in order.
var Queues = []Queue{SchedulingDLQ, Scheduling, Timers, StreamRecovery, LogCompactionDLQ, LogCompaction, EC2EventsDLQ, EC2Events, EventsDLQ, Events}

// SchedulerTimeout is the scheduler function's timeout, in seconds.
const SchedulerTimeout = 60

// CompactorTimeout is the log compactor's timeout, in seconds.
const CompactorTimeout = 300

// EdgeTimeout is the edge function's timeout, in seconds: at most the HTTP
// API's 30-second integration timeout
// (docs/adr/0006-ingress-and-native-api.md).
const EdgeTimeout = 30
