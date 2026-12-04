package integration_test

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/adapters/provision"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/event"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

var _ = Describe("Event logs against the stack", Ordered, Label(testsupport.Integration, testsupport.Req(33)), func() {
	var (
		st items.Events
		l  *event.Log
	)

	BeforeAll(func(ctx SpecContext) {
		e := stack.Use(ctx)
		c := provision.NewClients(provision.Endpoints{DynamoDB: e.DynamoDB, SQS: e.SQS, S3: e.S3},
			provision.Credentials{AccessKeyID: devstack.AccessKeyID, SecretAccessKey: devstack.SecretAccessKey, Region: devstack.Region})
		st = items.Events{Table: store.New(c.DynamoDB, defs.Thresh.Name)}
		l = &event.Log{Store: st}
	})

	jobEvent := func(pipeline, job string, v state.Version) event.Event {
		return event.Event{PipelineID: pipeline, BuildID: "B", Kind: event.KindJob, SubjectID: job, State: string(state.JobRunning), Version: v, OccurredAt: time.Now()}
	}

	It("numbers events written at once without a gap or a repeat, records each change once, and reads them back in pages", func(ctx SpecContext) {
		pipeline := unique("pipeline")
		var wg sync.WaitGroup
		for i := range 12 {
			for range 2 {
				wg.Go(func() {
					defer GinkgoRecover()
					Expect(l.Record(ctx, jobEvent(pipeline, fmt.Sprintf("J%d", i), 1))).To(Succeed())
				})
			}
		}
		wg.Wait()
		last, err := st.Last(ctx, pipeline)
		Expect(err).NotTo(HaveOccurred())
		Expect(last).To(Equal(uint64(12)))

		var got []event.Event
		cursor := ""
		for {
			p, err := l.Read(ctx, pipeline, cursor, 5)
			Expect(err).NotTo(HaveOccurred())
			if len(p.Events) == 0 {
				break
			}
			got, cursor = append(got, p.Events...), p.Cursor
		}
		subjects := map[string]bool{}
		for i, e := range got {
			Expect(e.Sequence).To(Equal(uint64(i + 1)))
			Expect(e.PipelineID).To(Equal(pipeline))
			Expect(e.State).To(Equal(string(state.JobRunning)))
			subjects[e.SubjectID] = true
		}
		Expect(subjects).To(HaveLen(12))
	})

	It("refuses an append whose last event is stale, and one whose change is recorded", func(ctx SpecContext) {
		pipeline := unique("pipeline")
		first := jobEvent(pipeline, "J", 1)
		first.Sequence = 1
		Expect(st.Append(ctx, 0, first, time.Now().Add(time.Hour))).To(Succeed())
		stale := jobEvent(pipeline, "J", 2)
		stale.Sequence = 1
		Expect(st.Append(ctx, 0, stale, time.Now().Add(time.Hour))).To(MatchError(event.ErrBusy))
		again := first
		again.Sequence = 2
		Expect(st.Append(ctx, 1, again, time.Now().Add(time.Hour))).To(MatchError(event.ErrExists))
		es, err := st.After(ctx, pipeline, 0, 10)
		Expect(err).NotTo(HaveOccurred())
		Expect(es).To(HaveLen(1))
	})
})

func unique(prefix string) string {
	b := make([]byte, 6)
	_, _ = rand.Read(b)
	return prefix + "-" + hex.EncodeToString(b)
}
