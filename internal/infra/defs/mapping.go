package defs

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
}
