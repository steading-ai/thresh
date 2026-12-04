// Package sqs is the local stand-in for a Lambda event-source mapping from
// an SQS queue (docs/adr/0007-local-emulation.md). It long-polls the queue
// and invokes a function with batches of messages, deleting each message
// the function handled and leaving the rest for the queue to deliver again
// once their visibility timeout passes, as
// https://docs.aws.amazon.com/lambda/latest/dg/with-sqs.html describes.
package sqs

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/shim/streams"
)

// Config is one mapping's settings.
type Config struct {
	// Queue is the name of the queue to read.
	Queue string
	// FunctionName names the function, and FunctionURLs are the invoke
	// URLs of its replicas: one poller runs for each, each sending its
	// replica at most one invocation at a time.
	FunctionName string
	FunctionURLs []string
	// BatchSize is the most messages one invocation receives, 1 to 10:
	// what one ReceiveMessage returns.
	BatchSize               int
	ReportBatchItemFailures bool
	// Region names the queue's region in each record's eventSourceARN.
	Region string
	// WaitTime is each ReceiveMessage's long poll, at most 20 seconds.
	WaitTime time.Duration
	// Listen is the address the shim serves its Handler on.
	Listen string
}

// Defaults returns the settings CreateEventSourceMapping applies to an SQS
// queue when a parameter is omitted, and the longest long poll.
func Defaults() Config {
	return Config{BatchSize: 10, Region: "us-east-1", WaitTime: 20 * time.Second, Listen: ":8080"}
}

// FromMapping returns the settings of a mapping in internal/infra/defs.
// The function's URLs are the caller's to fill in.
func FromMapping(m defs.QueueMapping) Config {
	c := Defaults()
	c.Queue = m.Queue
	c.FunctionName = m.Function
	c.BatchSize = m.BatchSize
	c.ReportBatchItemFailures = m.ReportBatchItemFailures
	return c
}

// The environment variables FromEnv reads, besides AWS_REGION. The
// function's are named as the streams shim names them.
const (
	EnvEventSourceQueue      = "EVENT_SOURCE_QUEUE"
	EnvBatchSize             = "BATCH_SIZE"
	EnvFunctionResponseTypes = "FUNCTION_RESPONSE_TYPES"
	EnvWaitTime              = "SHIM_WAIT_TIME_SECONDS"
	EnvListen                = "SHIM_LISTEN"
)

// FromEnv reads a Config from the environment, starting from Defaults.
func FromEnv(getenv func(string) string) (Config, error) {
	c := Defaults()
	c.Queue = getenv(EnvEventSourceQueue)
	c.FunctionName = getenv(streams.EnvFunctionName)
	if r := getenv("AWS_REGION"); r != "" {
		c.Region = r
	}
	if l := getenv(EnvListen); l != "" {
		c.Listen = l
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
	replicas, wait := 1, int(c.WaitTime/time.Second)
	integer(EnvBatchSize, &c.BatchSize)
	integer(streams.EnvFunctionReplicas, &replicas)
	integer(EnvWaitTime, &wait)
	c.WaitTime = time.Duration(wait) * time.Second
	for t := range strings.SplitSeq(getenv(EnvFunctionResponseTypes), ",") {
		switch strings.TrimSpace(t) {
		case "":
		case "ReportBatchItemFailures":
			c.ReportBatchItemFailures = true
		default:
			errs = append(errs, fmt.Errorf("%s: unknown response type %q", EnvFunctionResponseTypes, t))
		}
	}
	if url := getenv(streams.EnvFunctionURL); url != "" {
		urls, err := streams.FunctionURLs(url, replicas)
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

// Validate reports settings this shim can't honour: a missing queue or
// function, a batch larger than one ReceiveMessage returns, or a long poll
// SQS refuses.
func (c Config) Validate() error {
	var errs []error
	check := func(ok bool, format string, args ...any) {
		if !ok {
			errs = append(errs, fmt.Errorf(format, args...))
		}
	}
	check(c.Queue != "", "no queue: set %s", EnvEventSourceQueue)
	check(len(c.FunctionURLs) > 0, "no function: set %s", streams.EnvFunctionURL)
	check(c.BatchSize >= 1 && c.BatchSize <= 10, "batch size %d: want 1 to 10", c.BatchSize)
	check(c.WaitTime >= 0 && c.WaitTime <= 20*time.Second, "wait time %s: want 0 to 20 seconds", c.WaitTime)
	return errors.Join(errs...)
}
