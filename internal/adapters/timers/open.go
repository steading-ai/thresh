package timers

import (
	"context"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/scheduler"
	"github.com/aws/aws-sdk-go-v2/service/sqs"

	"github.com/steading-ai/thresh/internal/timers"
)

// Target is where fired deadlines go: the timers queue, by URL for SQS
// delays and by ARN for Scheduler, and the role Scheduler assumes to send
// to it; and Group, the schedule group Scheduler keeps them in, empty for
// the account's default group.
type Target struct {
	QueueURL, QueueARN, Role string
	Group                    string
}

// Open returns a Router over Scheduler and SQS delays that both deliver to
// t, with the AWS SDK's default configuration, and the Scheduler adapter
// the Router uses, which also keeps the reconciler's schedule.
func Open(ctx context.Context, t Target) (*timers.Router, Scheduler, error) {
	if t.QueueURL == "" || t.QueueARN == "" || t.Role == "" {
		return nil, Scheduler{}, fmt.Errorf("timers: the timers queue's URL and ARN and Scheduler's role are required, got %+v", t)
	}
	if err := CheckGroup(t.Group); err != nil {
		return nil, Scheduler{}, err
	}
	cfg, err := awsConfig(ctx)
	if err != nil {
		return nil, Scheduler{}, err
	}
	s := Scheduler{API: scheduler.NewFromConfig(cfg), Queue: t.QueueARN, Role: t.Role, Group: t.Group}
	return &timers.Router{Scheduler: s, Delay: Delay{API: sqs.NewFromConfig(cfg), QueueURL: t.QueueURL}}, s, nil
}

func awsConfig(ctx context.Context) (aws.Config, error) {
	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		return aws.Config{}, fmt.Errorf("timers: AWS configuration: %w", err)
	}
	return cfg, nil
}
