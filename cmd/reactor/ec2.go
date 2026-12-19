package main

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/aws/aws-lambda-go/events"

	"github.com/steading-ai/thresh/internal/exec/ec2"
	"github.com/steading-ai/thresh/internal/infra/defs"
)

// AgentVersion is the agent images/agent/VERSIONS pins, which the
// environment images carry.
const AgentVersion = "4.15.0"

// Invoke is the reactor's Lambda handler: a batch of stream records, of
// build and job changes from the events queue, or of EC2's events from
// the EC2 events queue.
func (f *function) Invoke(ctx context.Context, raw json.RawMessage) (any, error) {
	var peek struct {
		Records []struct {
			EventSource    string `json:"eventSource"`
			EventSourceARN string `json:"eventSourceARN"`
		} `json:"Records"`
	}
	if err := json.Unmarshal(raw, &peek); err != nil {
		return nil, fmt.Errorf("reactor: an invocation it can't read: %w", err)
	}
	if len(peek.Records) > 0 && peek.Records[0].EventSource == "aws:sqs" {
		var ev events.SQSEvent
		if err := json.Unmarshal(raw, &ev); err != nil {
			return nil, fmt.Errorf("reactor: an SQS batch it can't read: %w", err)
		}
		if f.eventsQueue != "" && queueName(peek.Records[0].EventSourceARN) == f.eventsQueue {
			return f.eventLog.Handle(ctx, ev), nil
		}
		return f.HandleEC2(ctx, ev), nil
	}
	var ev events.DynamoDBEvent
	if err := json.Unmarshal(raw, &ev); err != nil {
		return nil, fmt.Errorf("reactor: a stream batch it can't read: %w", err)
	}
	return f.Handle(ctx, ev)
}

// HandleEC2 reports EC2's events on the EC2 backend's environments. A
// message whose event it couldn't record, or whose instance EC2 doesn't
// describe yet, is delivered again; one it can't read, or that names
// nothing the backend reports, is dropped. A message from any queue but
// the EC2 events queue is logged and delivered again, so a mapping the
// reactor doesn't know sends its messages to their dead-letter queue
// rather than losing them.
func (f *function) HandleEC2(ctx context.Context, ev events.SQSEvent) events.SQSEventResponse {
	var resp events.SQSEventResponse
	for _, m := range ev.Records {
		if source := queueName(m.EventSourceARN); source != f.ec2Queue {
			f.logger().ErrorContext(ctx, "SQS message from a queue the reactor doesn't consume",
				"source", m.EventSourceARN, "message_id", m.MessageId, "events_queue", f.eventsQueue, "ec2_events_queue", f.ec2Queue)
			resp.BatchItemFailures = append(resp.BatchItemFailures, events.SQSBatchItemFailure{ItemIdentifier: m.MessageId})
			continue
		}
		n, ok := notice([]byte(m.Body))
		if !ok || f.ec2 == nil {
			continue
		}
		if err := f.ec2.Observe(ctx, n); err != nil {
			resp.BatchItemFailures = append(resp.BatchItemFailures, events.SQSBatchItemFailure{ItemIdentifier: m.MessageId})
		}
	}
	return resp
}

// queueName is the queue an SQS ARN or URL names: its last segment.
func queueName(arnOrURL string) string {
	return arnOrURL[strings.LastIndexAny(arnOrURL, ":/")+1:]
}

// consumedQueues names the queues the reactor's mappings read, from the
// events queue's URL: the deployment renames every queue of
// internal/infra/defs by replacing its "thresh" prefix with the
// deployment's name (contrib/terraform/modules/data), so the events
// queue's name gives the EC2 events queue's.
func consumedQueues(eventsURL string) (eventsQueue, ec2Queue string) {
	eventsQueue = queueName(eventsURL)
	deployment, ok := strings.CutSuffix(eventsQueue, strings.TrimPrefix(defs.Events.Name, "thresh"))
	if !ok {
		return eventsQueue, ""
	}
	return eventsQueue, deployment + strings.TrimPrefix(defs.EC2Events.Name, "thresh")
}

// notice reads an EventBridge event of EC2's: an instance state-change
// notification or a Spot interruption warning
// (https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/monitoring-instance-state-changes.html,
// https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/spot-instance-termination-notices.html).
func notice(body []byte) (ec2.Notice, bool) {
	var e struct {
		DetailType string    `json:"detail-type"`
		Source     string    `json:"source"`
		Time       time.Time `json:"time"`
		Detail     struct {
			InstanceID string `json:"instance-id"`
			State      string `json:"state"`
		} `json:"detail"`
	}
	if json.Unmarshal(body, &e) != nil || e.Source != "aws.ec2" || e.Detail.InstanceID == "" {
		return ec2.Notice{}, false
	}
	n := ec2.Notice{InstanceID: e.Detail.InstanceID, At: e.Time}
	switch e.DetailType {
	case "EC2 Instance State-change Notification":
		n.State = e.Detail.State
	case "EC2 Spot Instance Interruption Warning":
		n.Interruption = true
	default:
		return ec2.Notice{}, false
	}
	return n, true
}
