package devstack_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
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
				for m := most.Load(); n > m; m = most.Load() {
					if most.CompareAndSwap(m, n) {
						break
					}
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

	// A docker-compose that records when each call starts and ends stands
	// in for Compose, so the spec sees whether two changes to one stack
	// overlap, and a docker that lists no containers for the CLI.
	It("holds every change to a stack's containers apart, as concurrent Downs show", func(ctx SpecContext) {
		bin := GinkgoT().TempDir()
		log := filepath.Join(bin, "calls")
		script := "#!/bin/sh\necho \"start $(date +%s%N)\" >> " + log + "\nsleep 0.3\necho \"end $(date +%s%N)\" >> " + log + "\n"
		Expect(os.WriteFile(filepath.Join(bin, "docker-compose"), []byte(script), 0o755)).To(Succeed())
		Expect(os.WriteFile(filepath.Join(bin, "docker"), []byte("#!/bin/sh\n"), 0o755)).To(Succeed())
		GinkgoT().Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
		var wg sync.WaitGroup
		for range 3 {
			wg.Go(func() {
				defer GinkgoRecover()
				Expect(devstack.Down(ctx, root, "thresh-lock")).To(Succeed())
			})
		}
		wg.Wait()
		out, err := os.ReadFile(log)
		Expect(err).NotTo(HaveOccurred())
		lines := strings.Fields(string(out))
		Expect(lines).To(HaveLen(24), "three Downs, each stopping the stack and then removing it, each call a start and an end")
		for i := 0; i < len(lines); i += 4 {
			Expect([]string{lines[i], lines[i+2]}).To(Equal([]string{"start", "end"}), "calls never interleave: %v", lines)
		}
	})
})
