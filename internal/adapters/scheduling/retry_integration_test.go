package scheduling_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"github.com/aws/aws-lambda-go/events"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/adapters/provision"
	"github.com/steading-ai/thresh/internal/adapters/scheduling"
	"github.com/steading-ai/thresh/internal/devstack"
	domain "github.com/steading-ai/thresh/internal/domain/provision"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/scheduler"
	shim "github.com/steading-ai/thresh/internal/shim/sqs"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

// flaky is a scheduler.Store whose first read of a queue's counters fails,
// and which records when each pass began. Every pass after the first finds
// nothing runnable.
type flaky struct {
	mu     sync.Mutex
	passes []time.Time
}

func (f *flaky) Queue(context.Context, string) (scheduler.Queue, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.passes = append(f.passes, time.Now())
	if len(f.passes) == 1 {
		return scheduler.Queue{}, errors.New("throttled")
	}
	return scheduler.Queue{GlobalLimit: 1}, nil
}

func (f *flaky) began() []time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]time.Time(nil), f.passes...)
}

func (*flaky) Shares(context.Context, string) ([]scheduler.Share, error) { return nil, nil }
func (*flaky) Heads(context.Context, string, string, int) ([]scheduler.Head, error) {
	return nil, nil
}
func (*flaky) PipelineFull(context.Context, string) (bool, error)       { return false, nil }
func (*flaky) Mark(context.Context, string, string, bool, uint64) error { return nil }
func (*flaky) Forget(context.Context, string, string) error             { return nil }
func (*flaky) Wait(context.Context, string) error                       { return nil }
func (*flaky) Settle(context.Context, string) error                     { return nil }
func (*flaky) ReserveRound(context.Context, domain.Job, uint64) error   { return nil }

// invoker runs the handler in process, as the shim invokes a function.
type invoker struct{ h *scheduler.Handler }

func (i invoker) Invoke(ctx context.Context, payload []byte) ([]byte, error) {
	var ev events.SQSEvent
	if err := json.Unmarshal(payload, &ev); err != nil {
		return nil, err
	}
	resp, err := i.h.Handle(ctx, ev)
	if err != nil {
		return nil, err
	}
	return json.Marshal(resp)
}

var _ = Describe("a failed pass on the Compose stack's scheduling FIFO queue", Label(testsupport.Integration, testsupport.Req(16), testsupport.Req(17)), func() {
	It("lets the queue's next pass run within seconds, not after the visibility timeout", func(ctx SpecContext) {
		e := stack.Use(ctx)
		client := provision.NewClients(e.Provision(), devstack.Credentials()).SQS
		name := fmt.Sprintf("scheduling-retry-%d.fifo", time.Now().UnixNano())
		// The scheduling queue's own attributes, its dead-letter queue
		// aside, so a pass held until its visibility timeout would take
		// minutes.
		created, err := client.CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: &name, Attributes: map[string]string{
			string(sqstypes.QueueAttributeNameFifoQueue):           "true",
			string(sqstypes.QueueAttributeNameDeduplicationScope):  "messageGroup",
			string(sqstypes.QueueAttributeNameFifoThroughputLimit): "perMessageGroupId",
			string(sqstypes.QueueAttributeNameVisibilityTimeout):   strconv.Itoa(defs.Scheduling.VisibilityTimeout),
		}})
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx context.Context) {
			_, err := client.DeleteQueue(ctx, &sqs.DeleteQueueInput{QueueUrl: created.QueueUrl})
			Expect(err).NotTo(HaveOccurred())
		})
		q := scheduling.Queue{API: client, URL: *created.QueueUrl}

		store := &flaky{}
		log := slog.New(slog.NewTextHandler(io.Discard, nil))
		h := &scheduler.Handler{
			Scheduler: &scheduler.Scheduler{Store: store, Reserver: store},
			Enqueuer:  q, Retrier: q, Waiting: store, Log: log,
		}
		cfg := shim.FromMapping(defs.QueueMapping{Queue: name, Function: "scheduler", BatchSize: 10, ReportBatchItemFailures: true})
		cfg.FunctionURLs = []string{"in-process"}
		cfg.WaitTime = time.Second
		s := shim.New(cfg, client, invoker{h}, log)
		polling, stop := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() {
			defer GinkgoRecover()
			defer close(done)
			Expect(s.Run(polling)).To(Succeed())
		}()
		DeferCleanup(func() { stop(); <-done })

		Expect(q.Enqueue(ctx, "Q", "event-1")).To(Succeed())
		Eventually(store.began).WithContext(ctx).WithTimeout(30 * time.Second).WithPolling(100 * time.Millisecond).Should(HaveLen(2))
		passes := store.began()
		Expect(passes[1].Sub(passes[0])).To(BeNumerically("<", 10*time.Second),
			"the retry runs within seconds of the failed pass, not %d s later", defs.Scheduling.VisibilityTimeout)

		By("leaving nothing in flight for the queue's group")
		Eventually(func(ctx context.Context) (string, error) {
			attrs, err := client.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{QueueUrl: created.QueueUrl, AttributeNames: []sqstypes.QueueAttributeName{
				sqstypes.QueueAttributeNameApproximateNumberOfMessagesNotVisible,
			}})
			if err != nil {
				return "", err
			}
			return attrs.Attributes[string(sqstypes.QueueAttributeNameApproximateNumberOfMessagesNotVisible)], nil
		}).WithContext(ctx).WithTimeout(10 * time.Second).Should(Equal("0"))
	})
})
