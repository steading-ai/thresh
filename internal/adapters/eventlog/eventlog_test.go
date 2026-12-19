package eventlog_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/adapters/eventlog"
	"github.com/steading-ai/thresh/internal/domain/event"
	"github.com/steading-ai/thresh/internal/testsupport"
)

type sent struct{ in []*sqs.SendMessageInput }

func (s *sent) SendMessage(_ context.Context, in *sqs.SendMessageInput, _ ...func(*sqs.Options)) (*sqs.SendMessageOutput, error) {
	s.in = append(s.in, in)
	return &sqs.SendMessageOutput{}, nil
}

var _ = Describe("the events queue", Label(testsupport.Unit, testsupport.Req(33)), func() {
	It("sends an event in its pipeline's message group, deduplicated by the change it records", func(ctx SpecContext) {
		testsupport.ForbidNetwork()
		api := &sent{}
		q := eventlog.Queue{API: api, URL: "http://sqs/000000000000/thresh-events.fifo"}
		e := event.Event{PipelineID: "P", BuildID: "B", Kind: event.KindJob, SubjectID: "J", State: "running", Version: 3, OccurredAt: time.Date(2026, 12, 19, 0, 0, 0, 0, time.UTC)}
		Expect(q.Publish(ctx, e)).To(Succeed())
		Expect(api.in).To(HaveLen(1))
		got, err := event.Unmarshal([]byte(aws.ToString(api.in[0].MessageBody)))
		Expect(err).NotTo(HaveOccurred())
		Expect(got).To(Equal(e))
		Expect(aws.ToString(api.in[0].MessageGroupId)).To(Equal("P"))
		sum := sha256.Sum256([]byte("job#J#3"))
		Expect(aws.ToString(api.in[0].MessageDeduplicationId)).To(Equal(hex.EncodeToString(sum[:])))
		Expect(aws.ToString(api.in[0].QueueUrl)).To(Equal(q.URL))
	})
})
