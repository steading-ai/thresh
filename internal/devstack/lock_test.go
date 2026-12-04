package devstack_test

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("A stack's lock", Label(testsupport.Unit, testsupport.Req(34)), func() {
	var root string

	BeforeEach(func() { root = GinkgoT().TempDir() })

	// Each Lock opens the lock file afresh, so callers hold separate open
	// file descriptions, as callers in separate processes do.
	It("admits one holder at a time, and the rest in turn", func(ctx SpecContext) {
		var (
			held, most atomic.Int32
			wg         sync.WaitGroup
		)
		for range 4 {
			wg.Go(func() {
				defer GinkgoRecover()
				unlock, err := devstack.Lock(ctx, root, "thresh-lock")
				Expect(err).NotTo(HaveOccurred())
				n := held.Add(1)
				for m := most.Load(); n > m && !most.CompareAndSwap(m, n); m = most.Load() {
				}
				time.Sleep(150 * time.Millisecond)
				held.Add(-1)
				unlock()
			})
		}
		wg.Wait()
		Expect(most.Load()).To(Equal(int32(1)))
	})

	It("keeps stacks apart, and gives up waiting when its context ends", func(ctx SpecContext) {
		unlock, err := devstack.Lock(ctx, root, "thresh-a")
		Expect(err).NotTo(HaveOccurred())
		defer unlock()
		other, err := devstack.Lock(ctx, root, "thresh-b")
		Expect(err).NotTo(HaveOccurred())
		other()
		short, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
		defer cancel()
		_, err = devstack.Lock(short, root, "thresh-a")
		Expect(err).To(MatchError(context.DeadlineExceeded))
	})
})
