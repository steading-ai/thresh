package agent_test

import (
	"context"
	"fmt"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/agent"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// beats records the heartbeats the service hands the store.
type beats struct {
	agent.Store
	at map[string][]time.Time
}

func (b *beats) Heartbeat(_ context.Context, envID string, at time.Time) error {
	if envID == "missing" {
		return fmt.Errorf("environment %s: %w", envID, agent.ErrNotFound)
	}
	b.at[envID] = append(b.at[envID], at)
	return nil
}

var _ = Describe("An agent's heartbeat", Label(testsupport.Unit, testsupport.Req(21), testsupport.Op("agent.heartbeat")), func() {
	BeforeEach(testsupport.ForbidNetwork)

	It("hands each heartbeat to the store at the service's clock, which arms heartbeat loss again from it", func(ctx SpecContext) {
		now := time.Date(2026, 12, 4, 9, 0, 0, 0, time.UTC)
		b := &beats{at: map[string][]time.Time{}}
		s := &agent.Service{Store: b, Now: func() time.Time { return now }}
		for range 2 {
			at, err := s.Heartbeat(ctx, "E")
			Expect(err).NotTo(HaveOccurred())
			Expect(at).To(Equal(now))
			now = now.Add(time.Minute)
		}
		Expect(b.at["E"]).To(Equal([]time.Time{now.Add(-2 * time.Minute), now.Add(-time.Minute)}))
		_, err := s.Heartbeat(ctx, "missing")
		Expect(err).To(MatchError(agent.ErrNotFound))
	})
})
