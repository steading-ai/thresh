package logs_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"runtime"
	"runtime/debug"
	"runtime/metrics"
	"sync"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/logs"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// counting is a Blobs whose chunk objects all hold one body and whose
// uploads keep only their length, so a spec can measure what compaction
// holds without the fake holding the log.
type counting struct {
	*memory
	body    []byte
	written atomic.Int64
}

func (c *counting) Get(ctx context.Context, key string) ([]byte, error) {
	if key == logs.IndexKey("J") {
		return c.memory.Get(ctx, key)
	}
	return c.body, nil
}

func (c *counting) Upload(_ context.Context, _ string, write func(io.Writer) error) error {
	return write(writerFunc(func(p []byte) (int, error) {
		c.written.Add(int64(len(p)))
		return len(p), nil
	}))
}

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }

// heapPeak samples the bytes of live and unswept heap objects until stop
// is called, and returns the largest seen.
func heapPeak() (stop func() uint64) {
	sample := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}}
	var peak uint64
	done, quit := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for {
			metrics.Read(sample)
			peak = max(peak, sample[0].Value.Uint64())
			select {
			case <-quit:
				return
			case <-time.After(time.Millisecond):
			}
		}
	}()
	return func() uint64 {
		close(quit)
		<-done
		return peak
	}
}

var _ = Describe("Compacting a job's log", Label(testsupport.Unit, testsupport.Req(10), testsupport.Op("logs.chunk.upload")), func() {
	var (
		mem *memory
		svc *logs.Service
		ctx context.Context
	)

	BeforeEach(func() {
		ctx = context.Background()
		mem = newMemory()
		svc = &logs.Service{Store: mem, Blobs: mem, MaxJobRuntime: 24 * time.Hour, Now: func() time.Time { return t0 }}
	})

	It("compacts a log of 512 MiB with a heap far below it, never holding the log", func() {
		const chunks, size = 512, 1 << 20
		plain := make([]byte, size)
		_, _ = rand.Read(plain)
		blobs := &counting{memory: mem, body: gz(plain)}
		mem.chunks["J"] = mapOr(mem.chunks["J"])
		for i := range chunks {
			mem.chunks["J"][uint64(i+1)] = logs.Chunk{Sequence: uint64(i + 1), Offset: uint64(i * size), Size: size, Key: fmt.Sprintf("logs/J/chunks/%010d.gz", i+1)}
		}
		svc.Blobs = blobs

		defer debug.SetGCPercent(debug.SetGCPercent(10))
		runtime.GC()
		base := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}}
		metrics.Read(base)
		stop := heapPeak()
		Expect(svc.Compact(ctx, "J")).To(Succeed())
		peak := stop()

		Expect(blobs.written.Load()).To(Equal(int64(chunks * len(blobs.body))))
		Expect(mem.logs["J"].Length).To(Equal(uint64(chunks * size)))
		Expect(peak-base[0].Value.Uint64()).To(BeNumerically("<", 32<<20), "peak heap growth while writing 512 MiB")
	})

	It("reads chunks in offset order once, a page at a time", func() {
		_, ups := split(60)
		for _, u := range ups {
			Expect(mem.PutChunk(ctx, "J", logs.Chunk{Sequence: u.seq, Offset: u.offset, Size: uint64(len(u.data)), Body: gz(u.data)}, t0)).To(Succeed())
		}
		Expect(svc.Compact(ctx, "J")).To(Succeed())
		Expect(mem.pages).To(Equal((len(ups) + pageSize - 1) / pageSize))
		p, err := svc.Read(ctx, "J", 0, 1<<30)
		Expect(err).NotTo(HaveOccurred())
		Expect(p.Length).To(Equal(ups[len(ups)-1].offset + uint64(len(ups[len(ups)-1].data))))
	})

	It("lays chunks out again when one starts before an earlier one ends, keeping the earlier sequence's bytes", func() {
		original, ups := split(20)
		for _, u := range ups {
			Expect(mem.PutChunk(ctx, "J", logs.Chunk{Sequence: u.seq, Offset: u.offset, Size: uint64(len(u.data)), Body: gz(u.data)}, t0)).To(Succeed())
		}
		// Sequence 21 repeats bytes of the log's middle with other bytes.
		other := bytes.Repeat([]byte("X"), 50)
		Expect(mem.PutChunk(ctx, "J", logs.Chunk{Sequence: 21, Offset: ups[5].offset, Size: uint64(len(other)), Body: gz(other)}, t0)).To(Succeed())
		Expect(svc.Compact(ctx, "J")).To(Succeed())
		p, err := svc.Read(ctx, "J", 0, 1<<30)
		Expect(err).NotTo(HaveOccurred())
		Expect(bytes.Equal(p.Data, original)).To(BeTrue())
		Expect(p.Gaps).To(BeEmpty())
		Expect(mem.pages).To(BeNumerically(">", (len(ups)+1+pageSize-1)/pageSize), "read again to lay the chunks out")
	})

	It("records gaps, and the gap before a log's first chunk, from one pass", func() {
		for i, off := range []uint64{10, 20, 40} {
			Expect(mem.PutChunk(ctx, "J", logs.Chunk{Sequence: uint64(i + 1), Offset: off, Size: 5, Body: gz([]byte("abcde"))}, t0)).To(Succeed())
		}
		Expect(svc.Compact(ctx, "J")).To(Succeed())
		Expect(mem.logs["J"].Gaps).To(Equal([]logs.Gap{{Offset: 0, End: 10}, {Offset: 15, End: 20}, {Offset: 25, End: 40}}))
		Expect(mem.logs["J"].Length).To(Equal(uint64(45)))
	})

	It("writes nothing while another compaction's claim lasts, and takes the log over once the claim lapses", func() {
		_, ups := split(5)
		for _, u := range ups {
			Expect(mem.PutChunk(ctx, "J", logs.Chunk{Sequence: u.seq, Offset: u.offset, Size: uint64(len(u.data)), Body: gz(u.data)}, t0)).To(Succeed())
		}
		Expect(mem.Claim(ctx, "J", "other", t0.Add(time.Minute), t0)).To(Succeed())

		Expect(svc.Compact(ctx, "J")).To(MatchError(logs.ErrBusy))
		Expect(mem.objects).To(BeEmpty())
		Expect(mem.logs).To(BeEmpty())

		svc.Now = func() time.Time { return t0.Add(2 * time.Minute) }
		Expect(svc.Compact(ctx, "J")).To(Succeed())
		Expect(mem.logs).To(HaveKey("J"))
		Expect(mem.PutLog(ctx, "J", "other", logs.Log{})).To(MatchError(logs.ErrBusy), "the lapsed claim can no longer record the log")
	})

	It("lets one of two concurrent compactions write the log, and the other change nothing", func() {
		_, ups := split(8)
		for _, u := range ups {
			Expect(mem.PutChunk(ctx, "J", logs.Chunk{Sequence: u.seq, Offset: u.offset, Size: uint64(len(u.data)), Body: gz(u.data)}, t0)).To(Succeed())
		}
		var wg sync.WaitGroup
		errs := make([]error, 2)
		for i := range errs {
			wg.Go(func() { errs[i] = svc.Compact(ctx, "J") })
		}
		wg.Wait()
		Expect(errs).To(ContainElement(Succeed()))
		Expect(errs).To(HaveEach(Or(Not(HaveOccurred()), MatchError(logs.ErrBusy))))
		Expect(mem.logs).To(HaveKey("J"))
	})
})
