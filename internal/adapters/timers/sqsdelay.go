package timers

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"

	"github.com/steading-ai/thresh/internal/timers"
)

// SQSAPI is what Delay calls of the SQS client.
type SQSAPI interface {
	SendMessage(ctx context.Context, in *sqs.SendMessageInput, opts ...func(*sqs.Options)) (*sqs.SendMessageOutput, error)
}

// Delay arms deadlines as messages to the timers queue, delayed until
// they are due.
type Delay struct {
	API SQSAPI
	// QueueURL is the timers queue's URL.
	QueueURL string
	// Now is the clock; time.Now when nil.
	Now func() time.Time
}

var _ timers.Timers = Delay{}

// Arm implements timers.Timers. The delay is rounded up to a whole second
// and refused beyond timers.MaxDelay, which a message can't be delayed
// past; a deadline already due is sent at once.
func (d Delay) Arm(ctx context.Context, kind timers.Kind, entityID string, epoch int64, at time.Time) error {
	now := time.Now
	if d.Now != nil {
		now = d.Now
	}
	wait := at.Sub(now())
	if wait > timers.MaxDelay {
		return fmt.Errorf("timers: %s for %s is %s away, beyond an SQS delay", kind, entityID, wait.Round(time.Second))
	}
	body, err := json.Marshal(timers.Fired{Kind: kind, Entity: entityID, Epoch: epoch})
	if err != nil {
		return err
	}
	_, err = d.API.SendMessage(ctx, &sqs.SendMessageInput{
		QueueUrl:     aws.String(d.QueueURL),
		MessageBody:  aws.String(string(body)),
		DelaySeconds: int32(max(0, math.Ceil(wait.Seconds()))),
	})
	if err != nil {
		return fmt.Errorf("timers: send %s for %s: %w", kind, entityID, err)
	}
	return nil
}

// Disarm implements timers.Timers. A delayed message can't be withdrawn;
// the Dispatcher ignores it when it arrives at an old epoch.
func (Delay) Disarm(context.Context, timers.Kind, string) error { return nil }
