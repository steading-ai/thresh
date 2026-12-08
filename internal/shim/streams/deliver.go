package streams

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"os"
	"strings"
	"time"

	"github.com/aws/aws-lambda-go/events"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodbstreams/types"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
)

// piece is part of a batch still to deliver: the whole batch, what is left
// of it after a partial failure, or half of it after a bisect.
type piece struct {
	records []types.Record
	// retries counts the retries spent on the records so far. Bisecting
	// doesn't spend one.
	retries int
	// invokes counts every invocation that held the records.
	invokes int
}

// result is what one invocation of a piece decided.
type result struct {
	// failedAt is the index of the first record to retry, len(records)
	// when every record succeeded.
	failedAt int
	// complete is set when the whole piece failed: a function error, or a
	// response naming no record the piece holds. A response naming a
	// record is a partial failure, even when it names the first.
	complete bool
	// functionError is set when the function failed rather than
	// returning a response.
	functionError bool
}

// deliver delivers one batch from a shard, with the failure handling
// https://docs.aws.amazon.com/lambda/latest/dg/services-ddb-batchfailurereporting.html
// and https://docs.aws.amazon.com/lambda/latest/dg/services-dynamodb-errors.html
// describe:
//
//   - a function error, or a response the mapping can't use, fails the
//     whole piece; with BisectBatchOnFunctionError a piece of more than one
//     record is split in two, which spends no retry, and each half is
//     delivered in turn, and without it the piece is retried, spending a
//     retry;
//   - with ReportBatchItemFailures, a response naming records resumes from
//     the lowest one, spending a retry;
//   - a piece that fails once MaximumRetryAttempts are spent, or whose
//     records are older than MaximumRecordAge, is discarded, and its shard
//     and sequence-number range go to the on-failure queue.
//
// Pieces are delivered in order, so a later record never overtakes an
// earlier one of the same batch.
func (s *Shim) deliver(ctx context.Context, shardID string, batch []types.Record) {
	pending := []piece{{records: batch}}
	for len(pending) > 0 && ctx.Err() == nil {
		p := pending[0]
		if expired := s.expired(p.records); expired > 0 {
			s.discard(ctx, shardID, piece{records: p.records[:expired], retries: p.retries, invokes: p.invokes}, "RecordAgeExceeded", false)
			p.records = p.records[expired:]
			if len(p.records) == 0 {
				pending = pending[1:]
				continue
			}
		}
		r, invokes, ok := s.invoke(ctx, p.records)
		if !ok {
			return
		}
		p.invokes += invokes
		if r.failedAt == len(p.records) {
			pending = pending[1:]
			continue
		}
		if r.complete && s.cfg.BisectBatchOnFunctionError && len(p.records) > 1 {
			half := len(p.records) / 2
			pending = append([]piece{
				{records: p.records[:half], retries: p.retries, invokes: p.invokes},
				{records: p.records[half:], retries: p.retries, invokes: p.invokes},
			}, pending[1:]...)
			continue
		}
		// The records before failedAt are done.
		p.records = p.records[r.failedAt:]
		if s.cfg.MaximumRetryAttempts >= 0 && p.retries >= s.cfg.MaximumRetryAttempts {
			s.discard(ctx, shardID, p, "RetryAttemptsExhausted", r.functionError)
			pending = pending[1:]
			continue
		}
		p.retries++
		pending[0] = p
		if !sleep(ctx, RetryDelay) {
			return
		}
	}
}

// invoke delivers records once, or twice with RedeliverOnce or while
// RedeliverFile exists, reads the last response, and returns how many
// invocations completed. An invocation that doesn't complete is retried
// until it does, without spending a retry, as Lambda retries one it
// couldn't make; ok is false only when ctx ends.
func (s *Shim) invoke(ctx context.Context, records []types.Record) (r result, invokes int, ok bool) {
	e, err := event(s.streamArn, records)
	if err != nil {
		s.log.Error("build event", "error", err)
		return result{complete: true, functionError: true}, 0, true
	}
	payload, err := json.Marshal(e)
	if err != nil {
		s.log.Error("encode event", "error", err)
		return result{complete: true, functionError: true}, 0, true
	}
	deliveries := 1
	if s.redeliver() {
		deliveries = 2
	}
	var response []byte
	for range deliveries {
		for {
			response, err = s.invoker.Invoke(ctx, payload)
			if err == nil {
				break
			}
			if ctx.Err() != nil {
				return result{}, 0, false
			}
			s.log.Warn("invoke", "error", err)
			if !sleep(ctx, InvokeRetryDelay) {
				return result{}, 0, false
			}
		}
	}
	s.log.Info("delivered", "function", s.cfg.FunctionName, "records", len(records), "deliveries", deliveries, "lag_ms", lag(records, time.Now()).Milliseconds())
	if deliveries > 1 {
		s.log.Info("redelivered", "records", len(records), "deliveries", deliveries)
	}
	return s.read(response, records), deliveries, true
}

// lag is how long before now the oldest of records was written to the
// stream, as its ApproximateCreationDateTime says; 0 when none says.
func lag(records []types.Record, now time.Time) time.Duration {
	var d time.Duration
	for _, r := range records {
		if r.Dynamodb != nil && r.Dynamodb.ApproximateCreationDateTime != nil {
			d = max(d, now.Sub(*r.Dynamodb.ApproximateCreationDateTime))
		}
	}
	return d
}

// redeliver reports whether a batch is delivered twice.
func (s *Shim) redeliver() bool {
	if s.cfg.RedeliverOnce {
		return true
	}
	if s.cfg.RedeliverFile == "" {
		return false
	}
	_, err := os.Stat(s.cfg.RedeliverFile)
	return err == nil
}

// read decides what a response means for the records it answers.
func (s *Shim) read(response []byte, records []types.Record) result {
	if FunctionError(response) {
		return result{complete: true, functionError: true}
	}
	if !s.cfg.ReportBatchItemFailures {
		return result{failedAt: len(records)}
	}
	var resp events.DynamoDBEventResponse
	trimmed := strings.TrimSpace(string(response))
	if trimmed == "" || trimmed == "null" {
		return result{failedAt: len(records)}
	}
	if err := json.Unmarshal(response, &resp); err != nil {
		return result{complete: true}
	}
	index := make(map[string]int, len(records))
	for i, r := range records {
		index[aws.ToString(r.Dynamodb.SequenceNumber)] = i
	}
	failedAt := len(records)
	for _, f := range resp.BatchItemFailures {
		i, ok := index[f.ItemIdentifier]
		if !ok {
			// An empty, missing or unknown identifier fails the batch.
			return result{complete: true}
		}
		failedAt = min(failedAt, i)
	}
	return result{failedAt: failedAt}
}

// expired returns how many of the records, from the first, are older than
// MaximumRecordAge.
func (s *Shim) expired(records []types.Record) int {
	if s.cfg.MaximumRecordAge <= 0 {
		return 0
	}
	cutoff := s.now().Add(-s.cfg.MaximumRecordAge)
	n := 0
	for _, r := range records {
		t := r.Dynamodb.ApproximateCreationDateTime
		if t == nil || !t.Before(cutoff) {
			break
		}
		n++
	}
	return n
}

// OnFailure is the invocation record Lambda sends an SQS on-failure
// destination for a discarded stream batch
// (https://docs.aws.amazon.com/lambda/latest/dg/services-dynamodb-errors.html).
type OnFailure struct {
	RequestContext struct {
		RequestID              string `json:"requestId"`
		FunctionArn            string `json:"functionArn"`
		Condition              string `json:"condition"`
		ApproximateInvokeCount int    `json:"approximateInvokeCount"`
	} `json:"requestContext"`
	ResponseContext struct {
		StatusCode      int    `json:"statusCode"`
		ExecutedVersion string `json:"executedVersion"`
		FunctionError   string `json:"functionError,omitempty"`
	} `json:"responseContext"`
	Version            string             `json:"version"`
	Timestamp          string             `json:"timestamp"`
	DDBStreamBatchInfo DDBStreamBatchInfo `json:"DDBStreamBatchInfo"`
}

// DDBStreamBatchInfo locates a discarded batch in the stream.
type DDBStreamBatchInfo struct {
	ShardID                         string `json:"shardId"`
	StartSequenceNumber             string `json:"startSequenceNumber"`
	EndSequenceNumber               string `json:"endSequenceNumber"`
	ApproximateArrivalOfFirstRecord string `json:"approximateArrivalOfFirstRecord"`
	ApproximateArrivalOfLastRecord  string `json:"approximateArrivalOfLastRecord"`
	BatchSize                       int    `json:"batchSize"`
	StreamArn                       string `json:"streamArn"`
}

// discard gives up on a piece: it sends the piece's shard and
// sequence-number range, not its records, to the on-failure queue.
func (s *Shim) discard(ctx context.Context, shardID string, p piece, condition string, functionError bool) {
	first, last := p.records[0].Dynamodb, p.records[len(p.records)-1].Dynamodb
	var f OnFailure
	f.RequestContext.RequestID = requestID()
	f.RequestContext.FunctionArn = s.functionArn()
	f.RequestContext.Condition = condition
	f.RequestContext.ApproximateInvokeCount = p.invokes
	f.ResponseContext.StatusCode = 200
	f.ResponseContext.ExecutedVersion = "$LATEST"
	if functionError {
		f.ResponseContext.FunctionError = "Unhandled"
	}
	f.Version = "1.0"
	f.Timestamp = s.now().UTC().Format("2006-01-02T15:04:05.000Z")
	f.DDBStreamBatchInfo = DDBStreamBatchInfo{
		ShardID:                         shardID,
		StartSequenceNumber:             aws.ToString(first.SequenceNumber),
		EndSequenceNumber:               aws.ToString(last.SequenceNumber),
		ApproximateArrivalOfFirstRecord: arrival(first.ApproximateCreationDateTime),
		ApproximateArrivalOfLastRecord:  arrival(last.ApproximateCreationDateTime),
		BatchSize:                       len(p.records),
		StreamArn:                       s.streamArn,
	}
	log := s.log.With("shard", shardID, "start", f.DDBStreamBatchInfo.StartSequenceNumber, "end", f.DDBStreamBatchInfo.EndSequenceNumber, "condition", condition)
	if s.cfg.OnFailureQueueURL == "" {
		log.Error("discarded a batch with no on-failure destination")
		return
	}
	body, err := json.Marshal(f)
	if err != nil {
		log.Error("encode on-failure record", "error", err)
		return
	}
	for {
		_, err := s.sqs.SendMessage(ctx, &sqs.SendMessageInput{QueueUrl: &s.cfg.OnFailureQueueURL, MessageBody: aws.String(string(body))})
		if err == nil {
			log.Warn("discarded a batch")
			return
		}
		log.Error("send on-failure record", "error", err)
		if !sleep(ctx, InvokeRetryDelay) {
			return
		}
	}
}

// functionArn names the function in the stream's region and account.
func (s *Shim) functionArn() string {
	// arn:aws:dynamodb:<region>:<account>:table/<name>/stream/<label>
	parts := strings.SplitN(s.streamArn, ":", 6)
	region, account := "", ""
	if len(parts) == 6 {
		region, account = parts[3], parts[4]
	}
	return "arn:aws:lambda:" + region + ":" + account + ":function:" + s.cfg.FunctionName
}

func arrival(t *time.Time) string {
	if t == nil {
		return ""
	}
	return t.UTC().Format("2006-01-02T15:04:05Z")
}

func requestID() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	h := hex.EncodeToString(b)
	return h[:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:]
}
