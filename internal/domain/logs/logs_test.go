package logs_test

import (
	"bytes"
	"context"
	"crypto/rand"
	mrand "math/rand/v2"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/logs"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// upload is one chunk as the agent sends it.
type upload struct {
	seq, offset uint64
	data        []byte
}

// split cuts log into chunks, some of them random bytes larger than the
// inline limit once compressed, as the log streamer cuts them: sequences
// from 1, contiguous offsets.
func split(n int) ([]byte, []upload) {
	var log []byte
	var ups []upload
	for i := range n {
		var data []byte
		if i%7 == 3 {
			data = make([]byte, 10<<10)
			_, _ = rand.Read(data)
		} else {
			data = []byte(strings.Repeat("line \x1b[31mred\x1b[0m ✓ ", 3+i%5))
		}
		ups = append(ups, upload{seq: uint64(i + 1), offset: uint64(len(log)), data: data})
		log = append(log, data...)
	}
	return log, ups
}

var t0 = time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)

var _ = Describe("Job logs", Label(testsupport.Unit, testsupport.Req(10), testsupport.Op("logs.chunk.upload")), func() {
	var (
		mem *memory
		svc *logs.Service
		ctx context.Context
	)

	BeforeEach(func() {
		ctx = context.Background()
		mem = newMemory()
		mem.running("J", "E")
		svc = &logs.Service{Store: mem, Blobs: mem, MaxJobRuntime: 24 * time.Hour, Now: func() time.Time { return t0 }}
	})

	send := func(u upload) error {
		return svc.Append(ctx, "E", "J", u.seq, u.offset, uint64(len(u.data)), gz(u.data))
	}

	readAll := func() logs.Page {
		GinkgoHelper()
		p, err := svc.Read(ctx, "J", 0, 1<<30)
		Expect(err).NotTo(HaveOccurred())
		return p
	}

	It("reads back 50 chunks uploaded shuffled, 10 of them twice, as the original bytes with no gaps", func() {
		original, ups := split(50)
		sends := append(ups, ups[:10]...)
		mrand.Shuffle(len(sends), func(i, j int) { sends[i], sends[j] = sends[j], sends[i] })
		for _, u := range sends {
			Expect(send(u)).To(Succeed())
		}
		p := readAll()
		Expect(bytes.Equal(p.Data, original)).To(BeTrue())
		Expect(p.Gaps).To(BeEmpty())
		Expect(p.Length).To(Equal(uint64(len(original))))
		Expect(p.Next).To(Equal(uint64(len(original))))
		Expect(mem.objects).NotTo(BeEmpty(), "the large chunks went to objects")

		By("compacting it, and reading the same bytes back")
		Expect(svc.Compact(ctx, "J")).To(Succeed())
		Expect(readAll()).To(Equal(p))
		Expect(mem.ranges).To(Equal(1), "one ranged read of the compacted object")
	})

	It("reads chunks that arrive as sequences 3, 1, 2 in offset order", func() {
		original, ups := split(3)
		for _, i := range []int{2, 0, 1} {
			Expect(send(ups[i])).To(Succeed())
		}
		Expect(readAll().Data).To(Equal(original))
	})

	It("reports a missing chunk as a gap at its bytes, and returns the bytes either side", func() {
		original, ups := split(10)
		missing := ups[4]
		for i, u := range ups {
			if i != 4 {
				Expect(send(u)).To(Succeed())
			}
		}
		gap := logs.Gap{Offset: missing.offset, End: missing.offset + uint64(len(missing.data))}
		p := readAll()
		Expect(p.Gaps).To(Equal([]logs.Gap{gap}))
		want := append(append([]byte{}, original[:gap.Offset]...), original[gap.End:]...)
		Expect(p.Data).To(Equal(want))

		By("reading a range that starts inside the gap")
		p, err := svc.Read(ctx, "J", gap.Offset+1, 10)
		Expect(err).NotTo(HaveOccurred())
		Expect(p.Gaps).To(Equal([]logs.Gap{{Offset: gap.Offset + 1, End: min(gap.End, gap.Offset+11)}}))

		By("keeping the gap through compaction")
		Expect(svc.Compact(ctx, "J")).To(Succeed())
		Expect(readAll().Gaps).To(Equal([]logs.Gap{gap}))
		Expect(mem.logs["J"].Gaps).To(Equal([]logs.Gap{gap}))
	})

	It("accepts a repeat of a stored chunk once, and refuses other bytes under its sequence", func() {
		_, ups := split(8)
		for _, u := range ups {
			Expect(send(u)).To(Succeed())
		}
		before := readAll()
		Expect(send(ups[5])).To(Succeed())
		Expect(send(ups[3])).To(Succeed(), "a repeat of a chunk stored as an object")
		Expect(readAll()).To(Equal(before))

		other := ups[5]
		other.data = bytes.ToUpper(other.data)
		Expect(send(other)).To(MatchError(logs.ErrConflict))
		moved := ups[5]
		moved.offset++
		Expect(send(moved)).To(MatchError(logs.ErrConflict))
		Expect(readAll()).To(Equal(before))
	})

	It("stores the item of a large chunk whose first upload stopped after writing its object", func() {
		_, ups := split(4)
		big := ups[3]
		Expect(mem.Create(ctx, logs.ChunkKey("J", big.seq), gz(big.data))).To(Succeed())
		Expect(send(big)).To(Succeed())
		Expect(mem.chunks["J"]).To(HaveKey(big.seq))
	})

	It("refuses a body that isn't gzip or doesn't decompress to its size", func() {
		Expect(svc.Append(ctx, "E", "J", 1, 0, 5, []byte("hello"))).To(MatchError(logs.ErrBadChunk))
		Expect(svc.Append(ctx, "E", "J", 1, 0, 4, gz([]byte("hello")))).To(MatchError(logs.ErrBadChunk))
		Expect(svc.Append(ctx, "E", "J", 1, 0, 6, gz([]byte("hello")))).To(MatchError(logs.ErrBadChunk))
		Expect(mem.chunks).To(BeEmpty())
	})

	It("acknowledges an empty chunk without storing it", func() {
		Expect(svc.Append(ctx, "E", "J", 0, 0, 0, gz(nil))).To(Succeed())
		Expect(mem.chunks).To(BeEmpty())
	})

	It("refuses a chunk past the log's maximum size", func() {
		svc.MaxLogSize = 10
		Expect(svc.Append(ctx, "E", "J", 1, 0, 10, gz([]byte("0123456789")))).To(Succeed())
		Expect(svc.Append(ctx, "E", "J", 2, 10, 1, gz([]byte("x")))).To(MatchError(logs.ErrTooLarge))
	})

	It("writes a chunk to expire two days after the longest a job may run", func() {
		Expect(svc.Append(ctx, "E", "J", 1, 0, 2, gz([]byte("hi")))).To(Succeed())
		Expect(mem.expires["J/1"]).To(Equal(t0.Add(72 * time.Hour)))
	})

	It("keeps the bytes an earlier sequence claimed when two chunks overlap", func() {
		Expect(svc.Append(ctx, "E", "J", 1, 0, 6, gz([]byte("abcdef")))).To(Succeed())
		Expect(svc.Append(ctx, "E", "J", 2, 4, 4, gz([]byte("XYgh")))).To(Succeed())
		Expect(readAll().Data).To(Equal([]byte("abcdefgh")))
		Expect(svc.Compact(ctx, "J")).To(Succeed())
		Expect(readAll().Data).To(Equal([]byte("abcdefgh")))
	})

	It("reads part of a compacted log", func() {
		original, ups := split(20)
		for _, u := range ups {
			Expect(send(u)).To(Succeed())
		}
		Expect(svc.Compact(ctx, "J")).To(Succeed())
		p, err := svc.Read(ctx, "J", 100, 20000)
		Expect(err).NotTo(HaveOccurred())
		Expect(p.Data).To(Equal(original[100:20100]))
		Expect(p.Next).To(Equal(uint64(20100)))

		By("reading past the end")
		p, err = svc.Read(ctx, "J", uint64(len(original)), 100)
		Expect(err).NotTo(HaveOccurred())
		Expect(p.Data).To(BeEmpty())
		Expect(p.Next).To(Equal(uint64(len(original))))
	})

	It("leaves a compacted log as it is when compacted again", func() {
		_, ups := split(3)
		Expect(send(ups[0])).To(Succeed())
		Expect(svc.Compact(ctx, "J")).To(Succeed())
		before := mem.logs["J"]
		mem.objects[before.Object] = []byte("sentinel")
		Expect(svc.Compact(ctx, "J")).To(Succeed())
		Expect(mem.objects[before.Object]).To(Equal([]byte("sentinel")))
	})

	DescribeTable("refuses a chunk from an environment that doesn't own the job, or for a job taking none",
		func(prepare func(*memory), want error) {
			prepare(mem)
			Expect(svc.Append(ctx, "E", "J", 1, 0, 2, gz([]byte("hi")))).To(MatchError(want))
			Expect(mem.chunks).To(BeEmpty())
		},
		Entry("another environment's job", func(m *memory) { m.running("J", "OTHER") }, logs.ErrNotOwner),
		Entry("a job with no environment", func(m *memory) { m.running("J", "") }, logs.ErrNotOwner),
		Entry("no such job", func(m *memory) { delete(m.jobs, "J") }, logs.ErrNotOwner),
		Entry("a job not started", func(m *memory) { m.jobs["J"] = logs.Job{EnvID: "E", State: state.JobAcquired} }, logs.ErrInactive),
		Entry("a finished job", func(m *memory) { m.jobs["J"] = logs.Job{EnvID: "E", State: state.JobFinished} }, logs.ErrInactive),
	)

	DescribeTable("takes chunks while the job is running, canceling or timing out",
		func(s state.JobState) {
			mem.jobs["J"] = logs.Job{EnvID: "E", State: s}
			Expect(svc.Append(ctx, "E", "J", 1, 0, 2, gz([]byte("hi")))).To(Succeed())
		},
		Entry("running", state.JobRunning),
		Entry("canceling", state.JobCanceling),
		Entry("timing out", state.JobTimingOut),
	)
})
