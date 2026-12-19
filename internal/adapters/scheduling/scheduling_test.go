package scheduling_test

import (
	"context"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/adapters/scheduling"
	"github.com/steading-ai/thresh/internal/scheduler"
	"github.com/steading-ai/thresh/internal/testsupport"
)

type sent struct{ in []*sqs.SendMessageInput }

func (s *sent) SendMessage(_ context.Context, in *sqs.SendMessageInput, _ ...func(*sqs.Options)) (*sqs.SendMessageOutput, error) {
	s.in = append(s.in, in)
	return &sqs.SendMessageOutput{}, nil
}

var _ = Describe("the scheduling queue", Label(testsupport.Unit, testsupport.Req(17)), func() {
	It("sends a pass in the queue's message group, deduplicated by the ID it is given", func(ctx SpecContext) {
		testsupport.ForbidNetwork()
		api := &sent{}
		q := scheduling.Queue{API: api, URL: "http://sqs/000000000000/thresh-scheduling.fifo"}
		Expect(q.Enqueue(ctx, "Q", "d1")).To(Succeed())
		Expect(api.in).To(HaveLen(1))
		Expect(aws.ToString(api.in[0].MessageBody)).To(MatchJSON(`{"queue_id":"Q"}`))
		Expect(aws.ToString(api.in[0].MessageGroupId)).To(Equal("Q"))
		Expect(aws.ToString(api.in[0].MessageDeduplicationId)).To(Equal("d1"))
		Expect(aws.ToString(api.in[0].QueueUrl)).To(Equal(q.URL))
	})

	It("sends a retry in its queue's message group, carrying its count", func(ctx SpecContext) {
		testsupport.ForbidNetwork()
		api := &sent{}
		q := scheduling.Queue{API: api, URL: "http://sqs/000000000000/thresh-scheduling.fifo"}
		Expect(q.Retry(ctx, scheduler.Message{QueueID: "Q", Retry: 2}, "d2")).To(Succeed())
		Expect(api.in).To(HaveLen(1))
		Expect(aws.ToString(api.in[0].MessageBody)).To(MatchJSON(`{"queue_id":"Q","retry":2}`))
		Expect(aws.ToString(api.in[0].MessageGroupId)).To(Equal("Q"))
		Expect(aws.ToString(api.in[0].MessageDeduplicationId)).To(Equal("d2"))
	})
})
