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

	// drain appends every event of es through writers concurrent writers,
	// each taking batches of up to 10 from its own share of the subjects,
	// in version order, and trying a batch again while another writer
	// moves the log under it, as the queue would deliver it again.
	drain := func(ctx SpecContext, writers int, pipeline string, es []event.Event) {
		shares := make([][]event.Event, writers)
		for _, e := range es {
			var n int
			_, _ = fmt.Sscanf(e.SubjectID, "J%d", &n)
			shares[n%writers] = append(shares[n%writers], e)
		}
		var wg sync.WaitGroup
		for _, share := range shares {
			wg.Go(func() {
				defer GinkgoRecover()
				for start := 0; start < len(share); start += 10 {
					batch := share[start:min(start+10, len(share))]
					Eventually(func() error {
						_, stale, err := l.Append(ctx, pipeline, batch)
						Expect(stale).To(BeEmpty())
						return err
					}).WithContext(ctx).WithTimeout(time.Minute).WithPolling(10 * time.Millisecond).Should(Succeed())
				}
			})
		}
		wg.Wait()
	}

	readAll := func(ctx SpecContext, pipeline string) []event.Event {
		var got []event.Event
		cursor := ""
		for {
			p, err := l.Read(ctx, pipeline, cursor, 37)
			Expect(err).NotTo(HaveOccurred())
			if len(p.Events) == 0 {
				return got
			}
			got, cursor = append(got, p.Events...), p.Cursor
		}
	}

	It("numbers events appended by concurrent writers without a gap or a repeat, each subject's in version order, and reads them back in pages", func(ctx SpecContext) {
		pipeline := unique("pipeline")
		var es []event.Event
		for v := range state.Version(3) {
			for i := range 200 {
				e := jobEvent(pipeline, fmt.Sprintf("J%d", i), v+1)
				es = append(es, e, e)
			}
		}
		By("appending each change twice")
		drain(ctx, 4, pipeline, es)
		last, err := st.Last(ctx, pipeline)
		Expect(err).NotTo(HaveOccurred())
		Expect(last).To(Equal(uint64(600)))

		got := readAll(ctx, pipeline)
		Expect(got).To(HaveLen(600))
		latest := map[string]state.Version{}
		for i, e := range got {
			Expect(e.Sequence).To(Equal(uint64(i + 1)))
			Expect(e.Version).To(Equal(latest[e.SubjectID]+1), "%s's versions ascend, each once", e.SubjectID)
			latest[e.SubjectID] = e.Version
		}
		Expect(latest).To(HaveLen(200))
	})

	It("drops a change that arrives after a newer one of its subject, and keeps the log dense", func(ctx SpecContext) {
		pipeline := unique("pipeline")
		_, _, err := l.Append(ctx, pipeline, []event.Event{jobEvent(pipeline, "J", 1), jobEvent(pipeline, "J", 3)})
		Expect(err).NotTo(HaveOccurred())
		appended, stale, err := l.Append(ctx, pipeline, []event.Event{jobEvent(pipeline, "J", 2), jobEvent(pipeline, "K", 1)})
		Expect(err).NotTo(HaveOccurred())
		Expect(stale).To(HaveExactElements(HaveField("Version", state.Version(2))))
		Expect(appended).To(HaveExactElements(And(HaveField("SubjectID", "K"), HaveField("Sequence", uint64(3)))))
		got := readAll(ctx, pipeline)
		Expect(got).To(HaveLen(3))
		for i, e := range got {
			Expect(e.Sequence).To(Equal(uint64(i + 1)))
		}
	})

	It("refuses an append whose last event is stale, and one whose subject has the version logged", func(ctx SpecContext) {
		pipeline := unique("pipeline")
		first := jobEvent(pipeline, "J", 1)
		first.Sequence = 1
		Expect(st.AppendBatch(ctx, 0, []event.Event{first}, time.Now().Add(time.Hour))).To(Succeed())
		stale := jobEvent(pipeline, "K", 1)
		stale.Sequence = 1
		Expect(st.AppendBatch(ctx, 0, []event.Event{stale}, time.Now().Add(time.Hour))).To(MatchError(event.ErrBusy))
		again := first
		again.Sequence = 2
		Expect(st.AppendBatch(ctx, 1, []event.Event{again}, time.Now().Add(time.Hour))).To(MatchError(event.ErrExists))
		es, err := st.After(ctx, pipeline, 0, 10)
		Expect(err).NotTo(HaveOccurred())
		Expect(es).To(HaveLen(1))
		latest, err := st.Latest(ctx, pipeline, []event.Event{first, stale})
		Expect(err).NotTo(HaveOccurred())
		Expect(latest).To(Equal(map[event.Subject]state.Version{first.Subject(): 1}))
	})
})

func unique(prefix string) string {
	b := make([]byte, 6)
	_, _ = rand.Read(b)
	return prefix + "-" + hex.EncodeToString(b)
}
