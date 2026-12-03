package compaction_test

import (
	"context"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/adapters/compaction"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/testsupport"
)

type sent struct{ in []*sqs.SendMessageInput }

func (s *sent) SendMessage(_ context.Context, in *sqs.SendMessageInput, _ ...func(*sqs.Options)) (*sqs.SendMessageOutput, error) {
	s.in = append(s.in, in)
	return &sqs.SendMessageOutput{}, nil
}

var _ = Describe("The compaction queue", Label(testsupport.Unit, testsupport.Req(10), testsupport.Op("logs.chunk.upload")), func() {
	It("sends a job's compaction delayed by the edge's timeout", func(ctx SpecContext) {
		testsupport.ForbidNetwork()
		api := &sent{}
		q := compaction.Queue{API: api, URL: "http://sqs/000000000000/thresh-log-compaction", Delay: defs.EdgeTimeout * time.Second}
		Expect(q.Enqueue(ctx, "J")).To(Succeed())
		Expect(api.in).To(HaveLen(1))
		Expect(aws.ToString(api.in[0].MessageBody)).To(MatchJSON(`{"job_id":"J"}`))
		Expect(api.in[0].DelaySeconds).To(Equal(int32(30)))
		Expect(aws.ToString(api.in[0].QueueUrl)).To(Equal(q.URL))
	})
})
