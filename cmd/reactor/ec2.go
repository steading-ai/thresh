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
		if strings.HasSuffix(peek.Records[0].EventSourceARN, ":"+defs.Events.Name) {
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
// nothing the backend reports, is dropped.
func (f *function) HandleEC2(ctx context.Context, ev events.SQSEvent) events.SQSEventResponse {
	var resp events.SQSEventResponse
	for _, m := range ev.Records {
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
