package defs

// Queue describes an SQS queue. A FIFO queue's name ends in ".fifo".
type Queue struct {
	Name string
	FIFO bool
	// HighThroughput sets DeduplicationScope=messageGroup and
	// FifoThroughputLimit=perMessageGroupId on a FIFO queue.
	HighThroughput bool
	// VisibilityTimeout is in seconds; zero keeps SQS's default of 30.
	VisibilityTimeout int
	// DeadLetter names the queue that receives a message after
	// MaxReceives receives; empty for none.
	DeadLetter  string
	MaxReceives int
}

// The queues of docs/adr/0003-events-and-deadlines.md.
var (
	// SchedulingDLQ holds scheduling and activity-check messages that
	// failed five times.
	SchedulingDLQ = Queue{Name: "thresh-scheduling-dlq.fifo", FIFO: true}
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
)

// Queues lists every queue, each dead-letter queue before the queues that
// use it, so they can be created in order.
var Queues = []Queue{SchedulingDLQ, Scheduling, Timers, StreamRecovery}

// SchedulerTimeout is the scheduler function's timeout, in seconds.
const SchedulerTimeout = 60
