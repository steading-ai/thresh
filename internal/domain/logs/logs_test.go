package logs_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"math"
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

	// bytesOf is a page without its cursor, which names where a live read
	// stopped among the chunks, and without Final, which is set once the
	// log is compacted.
	bytesOf := func(p logs.Page) logs.Page {
		GinkgoHelper()
		Expect(p.Cursor).NotTo(BeEmpty())
		p.Cursor, p.Final = "", false
		return p
	}

	It("reads back 50 chunks uploaded shuffled, 10 of them twice, as the original bytes with no gaps, the same once compacted", func() {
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
		Expect(bytesOf(readAll())).To(Equal(bytesOf(p)))
		Expect(mem.ranges).To(Equal(1), "one ranged read of the compacted object")
		Expect(p.Final).To(BeFalse())
		Expect(readAll().Final).To(BeTrue(), "a compacted log is final")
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

	It("refuses a chunk whose size is over the largest chunk before decompressing it", func() {
		bomb := gz(make([]byte, 1<<20))
		Expect(svc.Append(ctx, "E", "J", 1, 0, logs.DefaultMaxChunkSize+1, bomb)).To(MatchError(logs.ErrTooLarge))
		svc.MaxChunkSize = 10
		Expect(svc.Append(ctx, "E", "J", 1, 0, 11, gz(make([]byte, 11)))).To(MatchError(logs.ErrTooLarge))
		Expect(mem.chunks).To(BeEmpty())
	})

	It("refuses a sequence that can't be keyed in order and bytes past the last offset", func() {
		Expect(svc.Append(ctx, "E", "J", logs.MaxSequence+1, 0, 2, gz([]byte("hi")))).To(MatchError(logs.ErrOutOfRange))
		Expect(svc.Append(ctx, "E", "J", 1, math.MaxUint64-1, 2, gz([]byte("hi")))).To(MatchError(logs.ErrOutOfRange))
		svc.MaxChunks = logs.MaxSequence
		Expect(svc.Append(ctx, "E", "J", logs.MaxSequence, 0, 2, gz([]byte("hi")))).To(Succeed())
	})

	It("refuses a chunk past the log's last sequence, which bounds its chunks", func() {
		Expect(svc.Append(ctx, "E", "J", logs.DefaultMaxChunks+1, 0, 2, gz([]byte("hi")))).To(MatchError(logs.ErrTooLarge))
		Expect(svc.Append(ctx, "E", "J", logs.DefaultMaxChunks, 0, 2, gz([]byte("hi")))).To(Succeed())
		svc.MaxChunks = 3
		Expect(svc.Append(ctx, "E", "J", 4, 2, 2, gz([]byte("hi")))).To(MatchError(logs.ErrTooLarge))
		Expect(mem.chunks["J"]).To(HaveLen(1))
	})

	It("refuses a chunk past the log's maximum without overflowing", func() {
		svc.MaxLogSize = 100
		Expect(svc.Append(ctx, "E", "J", 1, math.MaxUint64-5, 2, gz([]byte("hi")))).To(MatchError(logs.ErrTooLarge))
		Expect(svc.Append(ctx, "E", "J", 1, 99, 2, gz([]byte("hi")))).To(MatchError(logs.ErrTooLarge))
		Expect(svc.Append(ctx, "E", "J", 1, 98, 2, gz([]byte("hi")))).To(Succeed())
	})

	It("refuses a large chunk whose object holds other bytes from an earlier upload, and stores no item for it", func() {
		_, ups := split(4)
		big := ups[3]
		other := make([]byte, len(big.data))
		_, _ = rand.Read(other)
		Expect(mem.Create(ctx, logs.ChunkKey("J", big.seq), gz(other))).To(Succeed())
		Expect(send(big)).To(MatchError(logs.ErrConflict))
		Expect(mem.chunks["J"]).NotTo(HaveKey(big.seq))
	})

	It("reports a gap from offset 0 when the first chunk is missing", func() {
		_, ups := split(3)
		Expect(send(ups[1])).To(Succeed())
		Expect(send(ups[2])).To(Succeed())
		Expect(readAll().Gaps).To(Equal([]logs.Gap{{Offset: 0, End: ups[1].offset}}))
	})

	It("reads every range of a log with overlapping and missing chunks the same live and compacted", func() {
		Expect(svc.Append(ctx, "E", "J", 1, 0, 6, gz([]byte("abcdef")))).To(Succeed())
		Expect(svc.Append(ctx, "E", "J", 2, 4, 6, gz([]byte("XYghij")))).To(Succeed())
		Expect(svc.Append(ctx, "E", "J", 3, 2, 3, gz([]byte("ZZZ")))).To(Succeed())
		Expect(svc.Append(ctx, "E", "J", 4, 14, 4, gz([]byte("opqr")))).To(Succeed())
		type read struct{ from, limit uint64 }
		var reads []read
		for from := uint64(0); from <= 20; from++ {
			for _, limit := range []uint64{1, 3, 7, 30, math.MaxUint64} {
				reads = append(reads, read{from, limit})
			}
		}
		live := map[read]logs.Page{}
		for _, r := range reads {
			p, err := svc.Read(ctx, "J", r.from, r.limit)
			Expect(err).NotTo(HaveOccurred())
			live[r] = p
		}
		Expect(live[read{0, 30}].Data).To(Equal([]byte("abcdefghijopqr")))
		Expect(live[read{0, 30}].Gaps).To(Equal([]logs.Gap{{Offset: 10, End: 14}}))
		Expect(svc.Compact(ctx, "J")).To(Succeed())
		for _, r := range reads {
			p, err := svc.Read(ctx, "J", r.from, r.limit)
			Expect(err).NotTo(HaveOccurred())
			Expect(bytesOf(p)).To(Equal(bytesOf(live[r])), "from %d, limit %d", r.from, r.limit)
		}
	})

	It("writes nothing when compacting a log with no chunks", func() {
		Expect(svc.Compact(ctx, "J")).To(Succeed())
		Expect(mem.objects).To(BeEmpty())
		Expect(mem.logs).To(BeEmpty())
		Expect(bytesOf(readAll())).To(Equal(logs.Page{}))
	})

	// forge is a cursor naming sequence and offset, as the read's own are
	// laid out.
	forge := func(sequence, offset uint64) string {
		b := make([]byte, 17)
		b[0] = 1
		binary.BigEndian.PutUint64(b[1:], sequence)
		binary.BigEndian.PutUint64(b[9:], offset)
		return base64.RawURLEncoding.EncodeToString(b)
	}

	// hundredThousand stores 100,000 chunks of "hi" in sequence and offset
	// order, without Append's checks, which would take a while.
	hundredThousand := func() {
		gzHi := gz([]byte("hi"))
		mem.chunks["J"] = mapOr(mem.chunks["J"])
		for i := range 100_000 {
			mem.chunks["J"][uint64(i+1)] = logs.Chunk{Sequence: uint64(i + 1), Offset: uint64(i * 2), Size: 2, Body: gzHi}
		}
	}

	It("lays out 100,000 chunks out of offset order without comparing each with every other", func() {
		hundredThousand()
		mem.unordered["J"] = true
		p, err := svc.Read(ctx, "J", 199_990, 100)
		Expect(err).NotTo(HaveOccurred())
		Expect(p.Data).To(Equal([]byte("hihihihihi")))
	})

	It("reads the last page of a 100,000-chunk log from a bounded number of chunk items", func() {
		hundredThousand()
		p, err := svc.Read(ctx, "J", 199_990, 100)
		Expect(err).NotTo(HaveOccurred())
		Expect(p.Data).To(Equal([]byte("hihihihihi")))
		Expect(p.Next).To(Equal(uint64(200_000)))
		Expect(mem.calls).To(BeNumerically("<=", 1+1+17+2), "the order marker, the last chunk, a probe per bit of the sequences, and the window's two reads of 4 and 8")
		Expect(mem.items).To(BeNumerically("<=", 1+17+2*5), "the last chunk, the probes, and at most twice the window's 5 chunks")

		By("searching for a cursor that names sequence 0, as an empty log's read returns")
		mem.calls = 0
		p0, err := svc.ReadFrom(ctx, "J", forge(0, 199_990), 100)
		Expect(err).NotTo(HaveOccurred())
		Expect(p0.Data).To(Equal([]byte("hihihihihi")))
		Expect(mem.calls).To(BeNumerically("<=", 1+1+17+2))

		By("resuming from its cursor with no search")
		mem.calls, mem.items = 0, 0
		_, err = svc.ReadFrom(ctx, "J", p.Cursor, 100)
		Expect(err).NotTo(HaveOccurred())
		Expect(mem.calls).To(BeNumerically("<=", 5))
		Expect(mem.items).To(BeNumerically("<=", 3))
	})

	It("reads a whole log page by page through cursors, each page reading a few chunks", func() {
		original, ups := split(30)
		for _, u := range ups {
			Expect(send(u)).To(Succeed())
		}
		Expect(mem.unordered).To(BeEmpty())
		p, err := svc.Read(ctx, "J", 0, 1000)
		Expect(err).NotTo(HaveOccurred())
		got := p.Data
		// covering is how many chunks hold bytes of [from, end).
		covering := func(from, end uint64) int {
			n := 0
			for _, u := range ups {
				if u.offset < end && u.offset+uint64(len(u.data)) > from {
					n++
				}
			}
			return n
		}
		for p.Next < p.Length {
			mem.items = 0
			from := p.Next
			p, err = svc.ReadFrom(ctx, "J", p.Cursor, 1000)
			Expect(err).NotTo(HaveOccurred())
			Expect(mem.items).To(BeNumerically("<=", 2+max(4, 2*(covering(from, p.Next)+1))),
				"the cursor's chunk, the last, and at most twice the chunks the page covers and the one after")
			got = append(got, p.Data...)
		}
		Expect(got).To(Equal(original))

		By("refusing a cursor no read returned")
		_, err = svc.ReadFrom(ctx, "J", "not-a-cursor", 10)
		Expect(err).To(MatchError(logs.ErrCursor))

		By("resuming from a live cursor once the log is compacted")
		live, err := svc.Read(ctx, "J", 0, 100)
		Expect(err).NotTo(HaveOccurred())
		Expect(svc.Compact(ctx, "J")).To(Succeed())
		p, err = svc.ReadFrom(ctx, "J", live.Cursor, 100)
		Expect(err).NotTo(HaveOccurred())
		Expect(p.Data).To(Equal(original[100:200]))
	})

	It("reads every range of a log with sparse sequences and gaps as the full layout does, from an offset or a forged cursor", func() {
		_, ups := split(40)
		for i, u := range ups {
			if i%5 == 2 {
				continue
			}
			u.seq = uint64(i * 3)
			Expect(send(u)).To(Succeed())
		}
		Expect(mem.unordered).To(BeEmpty())
		length := ups[39].offset + uint64(len(ups[39].data))
		r := mrand.New(mrand.NewPCG(1, 2))
		for range 300 {
			from, limit := r.Uint64N(length+50), 1+r.Uint64N(3000)
			mem.unordered["J"] = false
			windowed, err := svc.Read(ctx, "J", from, limit)
			Expect(err).NotTo(HaveOccurred())
			// Sequence 117 is the last chunk, which starts after most
			// offsets, so the read searches as it would for a bare offset;
			// sequence 60 starts mid-log, so the read takes it as found
			// when it starts at or before from.
			hinted, err := svc.ReadFrom(ctx, "J", forge(117, from), limit)
			Expect(err).NotTo(HaveOccurred())
			midLog, err := svc.ReadFrom(ctx, "J", forge(60, from), limit)
			Expect(err).NotTo(HaveOccurred())
			mem.unordered["J"] = true
			laidOut, err := svc.Read(ctx, "J", from, limit)
			Expect(err).NotTo(HaveOccurred())
			Expect(bytesOf(windowed)).To(Equal(bytesOf(laidOut)), "from %d, limit %d", from, limit)
			Expect(bytesOf(hinted)).To(Equal(bytesOf(laidOut)), "from %d, limit %d, forged cursor", from, limit)
			Expect(bytesOf(midLog)).To(Equal(bytesOf(laidOut)), "from %d, limit %d, mid-log cursor", from, limit)
		}
	})

	It("marks a log whose chunks' offsets fall out of sequence order, whichever arrives last, and still reads it in offset order", func() {
		original, ups := split(4)
		Expect(send(ups[0])).To(Succeed())
		Expect(send(ups[2])).To(Succeed())
		Expect(mem.unordered).To(BeEmpty())
		swapped := upload{seq: ups[3].seq, offset: ups[1].offset, data: ups[1].data}
		Expect(send(swapped)).To(Succeed())
		Expect(mem.unordered).To(HaveKey("J"), "sequence 4 starts before sequence 3")
		Expect(send(upload{seq: ups[1].seq, offset: ups[3].offset, data: ups[3].data})).To(Succeed())
		want := append(append(append(append([]byte{}, ups[0].data...), ups[1].data...), ups[2].data...), ups[3].data...)
		Expect(want).To(Equal(original))
		Expect(readAll().Data).To(Equal(original))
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

func mapOr(m map[uint64]logs.Chunk) map[uint64]logs.Chunk {
	if m == nil {
		return map[uint64]logs.Chunk{}
	}
	return m
}
