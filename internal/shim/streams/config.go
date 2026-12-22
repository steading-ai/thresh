// Package streams is the local stand-in for a Lambda event-source mapping
// from a DynamoDB stream (docs/adr/0007-local-emulation.md, shim 1). It
// reads every shard of the stream through the DynamoDB Streams API and
// invokes a function with batches of records, with the delivery semantics
// docs/adr/0003-events-and-deadlines.md "Reactor" relies on.
package streams

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/steading-ai/thresh/internal/infra/defs"
)

// The starting positions a mapping accepts.
const (
	TrimHorizon = "TRIM_HORIZON"
	Latest      = "LATEST"
)

// Config is one mapping's settings, named as CreateEventSourceMapping
// names them
// (https://docs.aws.amazon.com/lambda/latest/api/API_CreateEventSourceMapping.html).
type Config struct {
	// EventSourceArn is the stream's ARN. When it is empty, Table names
	// the table whose latest stream to read.
	EventSourceArn string
	Table          string
	// FunctionName names the function in the on-failure record.
	FunctionName string
	// FunctionURLs are the invoke URLs of the function's replicas, each
	// sent at most one invocation at a time.
	FunctionURLs []string

	StartingPosition           string
	BatchSize                  int
	MaximumBatchingWindow      time.Duration
	ParallelizationFactor      int
	BisectBatchOnFunctionError bool
	// MaximumRetryAttempts is -1 for no limit.
	MaximumRetryAttempts int
	// MaximumRecordAge is zero for no limit.
	MaximumRecordAge        time.Duration
	ReportBatchItemFailures bool
	// FilterSortKeys, when set, are the sort keys whose records are
	// delivered, and FilterPartitionKeys the partition keys whose records
	// also are, by the record's new image; the rest, and every removal,
	// are passed over, as a mapping's filter does.
	FilterSortKeys      []string
	FilterPartitionKeys []string
	// OnFailureQueueURL is the SQS queue a discarded batch's shard and
	// sequence-number range goes to; empty discards it with a log line.
	OnFailureQueueURL string

	// RedeliverOnce is fault injection for specs: every batch is delivered
	// twice in a row, and the first response is ignored, as when Lambda
	// loses a checkpoint.
	RedeliverOnce bool
	// RedeliverFile turns RedeliverOnce on for a batch whose delivery
	// starts while a file exists at this path, so a spec can switch
	// redelivery on and off in a running shim.
	RedeliverFile string
}

// Defaults returns the settings CreateEventSourceMapping applies to a
// DynamoDB stream when a parameter is omitted.
func Defaults() Config {
	return Config{
		StartingPosition:      TrimHorizon,
		BatchSize:             100,
		ParallelizationFactor: 1,
		MaximumRetryAttempts:  -1,
	}
}

// FromMapping returns the settings of a mapping in internal/infra/defs.
// The function, its URLs, the stream and the on-failure queue's URL are
// the caller's to fill in.
func FromMapping(m defs.EventSourceMapping) Config {
	c := Config{
		Table:                      m.Table,
		FunctionName:               m.Function,
		StartingPosition:           m.StartingPosition,
		BatchSize:                  m.BatchSize,
		MaximumBatchingWindow:      time.Duration(m.MaximumBatchingWindowInSeconds) * time.Second,
		ParallelizationFactor:      m.ParallelizationFactor,
		BisectBatchOnFunctionError: m.BisectBatchOnFunctionError,
		MaximumRetryAttempts:       m.MaximumRetryAttempts,
		ReportBatchItemFailures:    m.ReportBatchItemFailures,
		FilterSortKeys:             m.FilterSortKeys,
		FilterPartitionKeys:        m.FilterPartitionKeys,
	}
	if m.MaximumRecordAgeInSeconds > 0 {
		c.MaximumRecordAge = time.Duration(m.MaximumRecordAgeInSeconds) * time.Second
	}
	return c
}

// The environment variables FromEnv reads.
const (
	EnvEventSourceArn             = "EVENT_SOURCE_ARN"
	EnvEventSourceTable           = "EVENT_SOURCE_TABLE"
	EnvFunctionName               = "FUNCTION_NAME"
	EnvFunctionURL                = "FUNCTION_URL"
	EnvFunctionReplicas           = "FUNCTION_REPLICAS"
	EnvStartingPosition           = "STARTING_POSITION"
	EnvBatchSize                  = "BATCH_SIZE"
	EnvMaximumBatchingWindow      = "MAXIMUM_BATCHING_WINDOW_IN_SECONDS"
	EnvParallelizationFactor      = "PARALLELIZATION_FACTOR"
	EnvBisectBatchOnFunctionError = "BISECT_BATCH_ON_FUNCTION_ERROR"
	EnvMaximumRetryAttempts       = "MAXIMUM_RETRY_ATTEMPTS"
	EnvMaximumRecordAge           = "MAXIMUM_RECORD_AGE_IN_SECONDS"
	EnvFunctionResponseTypes      = "FUNCTION_RESPONSE_TYPES"
	EnvDestinationOnFailure       = "DESTINATION_ON_FAILURE"
	EnvRedeliverOnce              = "SHIM_REDELIVER_ONCE"
	EnvRedeliverFile              = "SHIM_REDELIVER_FILE"
	EnvFilterSortKeys             = "FILTER_SORT_KEYS"
	EnvFilterPartitionKeys        = "FILTER_PARTITION_KEYS"
)

// replicaPlaceholder in FUNCTION_URL stands for a replica's number, 1 to
// FUNCTION_REPLICAS, as Compose numbers a service's containers.
const replicaPlaceholder = "{n}"

// FromEnv reads a Config from the environment variables above, starting
// from Defaults. FUNCTION_URL is one replica's invoke URL, or a template
// whose {n} is each replica's number when FUNCTION_REPLICAS is more than
// one. FUNCTION_RESPONSE_TYPES is a comma-separated list, and
// DESTINATION_ON_FAILURE an SQS queue URL.
func FromEnv(getenv func(string) string) (Config, error) {
	c := Defaults()
	c.EventSourceArn = getenv(EnvEventSourceArn)
	c.Table = getenv(EnvEventSourceTable)
	c.FunctionName = getenv(EnvFunctionName)
	c.OnFailureQueueURL = getenv(EnvDestinationOnFailure)
	c.RedeliverFile = getenv(EnvRedeliverFile)
	if v := getenv(EnvStartingPosition); v != "" {
		c.StartingPosition = v
	}
	var errs []error
	integer := func(name string, dst *int) {
		if v := getenv(name); v != "" {
			n, err := strconv.Atoi(v)
			if err != nil {
				errs = append(errs, fmt.Errorf("%s=%q: not an integer", name, v))
				return
			}
			*dst = n
		}
	}
	boolean := func(name string, dst *bool) {
		if v := getenv(name); v != "" {
			b, err := strconv.ParseBool(v)
			if err != nil {
				errs = append(errs, fmt.Errorf("%s=%q: not true or false", name, v))
				return
			}
			*dst = b
		}
	}
	window, age, replicas := 0, -1, 1
	integer(EnvBatchSize, &c.BatchSize)
	integer(EnvMaximumBatchingWindow, &window)
	integer(EnvParallelizationFactor, &c.ParallelizationFactor)
	integer(EnvMaximumRetryAttempts, &c.MaximumRetryAttempts)
	integer(EnvMaximumRecordAge, &age)
	integer(EnvFunctionReplicas, &replicas)
	boolean(EnvBisectBatchOnFunctionError, &c.BisectBatchOnFunctionError)
	boolean(EnvRedeliverOnce, &c.RedeliverOnce)
	c.MaximumBatchingWindow = time.Duration(window) * time.Second
	switch {
	case age == -1:
	case age >= 60 && age <= 604800:
		c.MaximumRecordAge = time.Duration(age) * time.Second
	default:
		errs = append(errs, fmt.Errorf("%s=%d: want -1, or 60 to 604800", EnvMaximumRecordAge, age))
	}
	for t := range strings.SplitSeq(getenv(EnvFunctionResponseTypes), ",") {
		switch strings.TrimSpace(t) {
		case "":
		case "ReportBatchItemFailures":
			c.ReportBatchItemFailures = true
		default:
			errs = append(errs, fmt.Errorf("%s: unknown response type %q", EnvFunctionResponseTypes, t))
		}
	}
	for k := range strings.SplitSeq(getenv(EnvFilterSortKeys), ",") {
		if k = strings.TrimSpace(k); k != "" {
			c.FilterSortKeys = append(c.FilterSortKeys, k)
		}
	}
	for k := range strings.SplitSeq(getenv(EnvFilterPartitionKeys), ",") {
		if k = strings.TrimSpace(k); k != "" {
			c.FilterPartitionKeys = append(c.FilterPartitionKeys, k)
		}
	}
	if url := getenv(EnvFunctionURL); url != "" {
		urls, err := FunctionURLs(url, replicas)
		if err != nil {
			errs = append(errs, err)
		}
		c.FunctionURLs = urls
	}
	if err := errors.Join(errs...); err != nil {
		return c, err
	}
	return c, c.Validate()
}

// FunctionURLs expands url, the value of FUNCTION_URL, to the invoke URLs
// of replicas replicas: each replica's number replaces {n}, and a url with
// no {n} names the one replica.
func FunctionURLs(url string, replicas int) ([]string, error) {
	if replicas < 1 {
		return nil, fmt.Errorf("%s=%d: want at least 1", EnvFunctionReplicas, replicas)
	}
	if !strings.Contains(url, replicaPlaceholder) {
		if replicas != 1 {
			return nil, fmt.Errorf("%s has no %s for %d replicas", EnvFunctionURL, replicaPlaceholder, replicas)
		}
		return []string{url}, nil
	}
	urls := make([]string, replicas)
	for i := range urls {
		urls[i] = strings.ReplaceAll(url, replicaPlaceholder, strconv.Itoa(i+1))
	}
	return urls, nil
}

// Validate reports settings outside the ranges CreateEventSourceMapping
// accepts for a DynamoDB stream, and a missing stream or function.
func (c Config) Validate() error {
	var errs []error
	check := func(ok bool, format string, args ...any) {
		if !ok {
			errs = append(errs, fmt.Errorf(format, args...))
		}
	}
	check(c.EventSourceArn != "" || c.Table != "", "no stream: set %s or %s", EnvEventSourceArn, EnvEventSourceTable)
	check(len(c.FunctionURLs) > 0, "no function: set %s", EnvFunctionURL)
	check(c.StartingPosition == TrimHorizon || c.StartingPosition == Latest, "starting position %q: want %s or %s", c.StartingPosition, TrimHorizon, Latest)
	check(c.BatchSize >= 1 && c.BatchSize <= 10000, "batch size %d: want 1 to 10000", c.BatchSize)
	check(c.MaximumBatchingWindow >= 0 && c.MaximumBatchingWindow <= 300*time.Second, "batching window %s: want 0 to 300 seconds", c.MaximumBatchingWindow)
	check(c.ParallelizationFactor >= 1 && c.ParallelizationFactor <= 10, "parallelization factor %d: want 1 to 10", c.ParallelizationFactor)
	check(c.MaximumRetryAttempts >= -1 && c.MaximumRetryAttempts <= 10000, "maximum retry attempts %d: want -1 to 10000", c.MaximumRetryAttempts)
	return errors.Join(errs...)
}
