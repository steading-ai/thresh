package handlers_test

import (
	"context"
	"fmt"
	"time"

	"github.com/aws/aws-lambda-go/events"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/reactor"
	"github.com/steading-ai/thresh/internal/reactor/handlers"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/timers"
)

// armed records what a handler armed and disarmed.
type armed struct{ calls []string }

func (a *armed) Arm(_ context.Context, kind timers.Kind, id string, epoch int64, at time.Time) error {
	a.calls = append(a.calls, fmt.Sprintf("arm %s %s %d %s", kind, id, epoch, at.UTC().Format(time.RFC3339)))
	return nil
}

func (a *armed) Disarm(_ context.Context, kind timers.Kind, id string) error {
	a.calls = append(a.calls, fmt.Sprintf("disarm %s %s", kind, id))
	return nil
}

// jobImages decodes any item as a job, holding its attributes.
type jobImages struct{}

func (jobImages) Decode(_ reactor.Key, image map[string]events.DynamoDBAttributeValue) (reactor.Entity, any, error) {
	return reactor.EntityJob, image, nil
}

var _ = Describe("The deadline handler", Label(testsupport.Unit, testsupport.Req(23), testsupport.Req(20)), func() {
	BeforeEach(testsupport.ForbidNetwork)

	image := func(version int, attrs ...string) map[string]events.DynamoDBAttributeValue {
		m := map[string]events.DynamoDBAttributeValue{"version": events.NewNumberAttribute(fmt.Sprint(version))}
		for i := 0; i+1 < len(attrs); i += 2 {
			if attrs[i][len(attrs[i])-len("epoch"):] == "epoch" {
				m[attrs[i]] = events.NewNumberAttribute(attrs[i+1])
			} else {
				m[attrs[i]] = events.NewStringAttribute(attrs[i+1])
			}
		}
		return m
	}

	dispatch := func(ctx SpecContext, old, cur map[string]events.DynamoDBAttributeValue) []string {
		GinkgoHelper()
		a := &armed{}
		reg := &reactor.Registry{}
		handlers.Deadlines(reg, a)
		c, err := reactor.Decode(events.DynamoDBEventRecord{Change: events.DynamoDBStreamRecord{
			Keys:     map[string]events.DynamoDBAttributeValue{"pk": events.NewStringAttribute("JOB#J"), "sk": events.NewStringAttribute("JOB")},
			OldImage: old, NewImage: cur,
		}}, jobImages{})
		Expect(err).NotTo(HaveOccurred())
		Expect(reg.Dispatch(ctx, c)).To(Succeed())
		return a.calls
	}

	It("arms a deadline whose epoch moved with a due time, at that epoch and time", func(ctx SpecContext) {
		Expect(dispatch(ctx, image(3),
			image(4, "deadline.termination_grace.epoch", "1", "deadline.termination_grace.due", "2026-12-04T09:00:30.000Z"),
		)).To(Equal([]string{"arm termination_grace J 1 2026-12-04T09:00:30Z"}))
	})

	It("disarms a deadline whose epoch moved and whose due time is gone", func(ctx SpecContext) {
		Expect(dispatch(ctx,
			image(4, "deadline.termination_grace.epoch", "1", "deadline.termination_grace.due", "2026-12-04T09:00:30.000Z"),
			image(5, "deadline.termination_grace.epoch", "2"),
		)).To(Equal([]string{"disarm termination_grace J"}))
	})

	It("leaves a deadline that had no due time when its epoch moves without one, as a job without a timeout ends", func(ctx SpecContext) {
		Expect(dispatch(ctx, image(4), image(5, "deadline.job_timeout.epoch", "1"))).To(BeEmpty())
	})

	It("arms an item created armed", func(ctx SpecContext) {
		Expect(dispatch(ctx, nil,
			image(1, "deadline.env_lifetime.epoch", "1", "deadline.env_lifetime.due", "2026-12-04T13:00:00.000Z"),
		)).To(Equal([]string{"arm env_lifetime J 1 2026-12-04T13:00:00Z"}))
	})

	It("leaves a deadline whose epoch the write didn't move, as a heartbeat or log append leaves it", func(ctx SpecContext) {
		armedGrace := image(4, "deadline.termination_grace.epoch", "1", "deadline.termination_grace.due", "2026-12-04T09:00:30.000Z")
		Expect(dispatch(ctx, armedGrace, image(5, "deadline.termination_grace.epoch", "1", "deadline.termination_grace.due", "2026-12-04T09:00:30.000Z"))).To(BeEmpty())
	})

	It("refuses a record whose deadline attributes it can't read", func() {
		_, err := reactor.Decode(events.DynamoDBEventRecord{Change: events.DynamoDBStreamRecord{
			Keys:     map[string]events.DynamoDBAttributeValue{"pk": events.NewStringAttribute("JOB#J"), "sk": events.NewStringAttribute("JOB")},
			NewImage: image(1, "deadline.termination_grace.epoch", "1", "deadline.termination_grace.due", "soon"),
		}}, jobImages{})
		Expect(err).To(MatchError(ContainSubstring("deadline.termination_grace.due")))
	})
})
