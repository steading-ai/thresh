package idle_test

import (
	"context"
	"errors"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/scheduler"
	"github.com/aws/aws-sdk-go-v2/service/scheduler/types"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/adapters/idle"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/timers"
)

// fakeSchedules answers GetSchedule from the names it holds, or with err.
type fakeSchedules struct {
	names map[string]bool
	err   error
	asked []string
}

func (f *fakeSchedules) GetSchedule(_ context.Context, in *scheduler.GetScheduleInput, _ ...func(*scheduler.Options)) (*scheduler.GetScheduleOutput, error) {
	f.asked = append(f.asked, aws.ToString(in.Name))
	switch {
	case f.err != nil:
		return nil, f.err
	case !f.names[aws.ToString(in.Name)]:
		return nil, &types.ResourceNotFoundException{Message: aws.String("missing")}
	}
	return &scheduler.GetScheduleOutput{Name: in.Name}, nil
}

var _ = Describe("The idle probe", Label(testsupport.Unit, testsupport.Req(17)), func() {
	It("sees the reconciler's schedule while it exists", func(ctx SpecContext) {
		f := &fakeSchedules{names: map[string]bool{timers.ReconcilerSchedule: true}}
		got, err := idle.Probe{Schedules: f}.ReconcilerScheduled(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(got).To(BeTrue())
		Expect(f.asked).To(Equal([]string{timers.ReconcilerSchedule}))
	})

	It("reads a schedule Scheduler doesn't find as none", func(ctx SpecContext) {
		got, err := idle.Probe{Schedules: &fakeSchedules{}}.ReconcilerScheduled(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(got).To(BeFalse())
	})

	It("returns any other error, rather than reading it as no schedule", func(ctx SpecContext) {
		denied := errors.New("AccessDeniedException")
		_, err := idle.Probe{Schedules: &fakeSchedules{err: denied}}.ReconcilerScheduled(ctx)
		Expect(err).To(MatchError(denied))
	})
})
