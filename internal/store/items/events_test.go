package items_test

import (
	"crypto/rand"
	"encoding/hex"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	adapters "github.com/steading-ai/thresh/internal/adapters/provision"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/event"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

var _ = Describe("Event logs' items", Label(testsupport.Integration, testsupport.Req(33)), func() {
	It("counts a change the legacy key records as logged, and writes a subject's item at its latest version", func(ctx SpecContext) {
		e := stack.Use(ctx)
		c := adapters.NewClients(adapters.Endpoints{DynamoDB: e.DynamoDB, SQS: e.SQS, S3: e.S3},
			adapters.Credentials{AccessKeyID: devstack.AccessKeyID, SecretAccessKey: devstack.SecretAccessKey, Region: devstack.Region})
		table := store.New(c.DynamoDB, defs.Thresh.Name)
		st := items.Events{Table: table}
		b := make([]byte, 6)
		_, _ = rand.Read(b)
		pipeline := "pipeline-" + hex.EncodeToString(b)
		job := func(id string, v state.Version) event.Event {
			return event.Event{PipelineID: pipeline, BuildID: "B", Kind: event.KindJob, SubjectID: id, State: "running", Version: v, OccurredAt: time.Now()}
		}

		legacy, err := items.Encode(items.NameGuard{K: store.Key{PK: "EVENTS#" + pipeline, SK: "KEY#job#L#4"}})
		Expect(err).NotTo(HaveOccurred())
		Expect(table.Create(ctx, legacy)).To(Succeed())

		first, second := job("J", 1), job("J", 2)
		first.Sequence, second.Sequence = 1, 2
		Expect(st.AppendBatch(ctx, 0, []event.Event{first, second}, time.Now().Add(time.Hour))).To(Succeed())
		it, err := table.Get(ctx, items.EventSubjectKey(pipeline, first.Subject()), true)
		Expect(err).NotTo(HaveOccurred())
		sub, err := items.Decode[items.EventSubject](it)
		Expect(err).NotTo(HaveOccurred())
		Expect(sub.Version).To(Equal(state.Version(2)))
		Expect(sub.Sequence).To(Equal(uint64(2)))

		latest, err := st.Latest(ctx, pipeline, []event.Event{job("J", 3), job("L", 4), job("M", 1)})
		Expect(err).NotTo(HaveOccurred())
		Expect(latest).To(Equal(map[event.Subject]state.Version{
			{Kind: event.KindJob, ID: "J"}: 2,
			{Kind: event.KindJob, ID: "L"}: 4,
		}))

		By("refusing more events than one transaction holds")
		var many []event.Event
		for i := range items.MaxEventBatch + 1 {
			e := job("N", state.Version(i+1))
			e.Sequence = uint64(i + 3)
			many = append(many, e)
		}
		Expect(st.AppendBatch(ctx, 2, many, time.Now())).To(MatchError(ContainSubstring("events in one append")))
	})
})
