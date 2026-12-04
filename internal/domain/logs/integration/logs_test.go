package integration_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"io"
	mrand "math/rand/v2"
	"slices"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/adapters/blobs"
	"github.com/steading-ai/thresh/internal/adapters/provision"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/logs"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

var _ = Describe("Job logs against the stack", Ordered, Label(testsupport.Integration, testsupport.Req(10), testsupport.Op("logs.chunk.upload")), func() {
	var (
		table  *store.Table
		bucket blobs.Bucket
		svc    *logs.Service
	)

	BeforeAll(func(ctx SpecContext) {
		e := stack.Use(ctx)
		c := provision.NewClients(provision.Endpoints{DynamoDB: e.DynamoDB, SQS: e.SQS, S3: e.S3},
			provision.Credentials{AccessKeyID: devstack.AccessKeyID, SecretAccessKey: devstack.SecretAccessKey, Region: devstack.Region})
		table = store.New(c.DynamoDB, defs.Thresh.Name)
		bucket = blobs.Bucket{API: c.S3, Name: defs.Store.Name}
		svc = &logs.Service{Store: items.Logs{Table: table}, Blobs: bucket, MaxJobRuntime: time.Hour}
	})

	// running makes a running job owned by an environment, and returns
	// both IDs.
	running := func(ctx context.Context) (envID, jobID string) {
		GinkgoHelper()
		envID, jobID = unique("env"), unique("job")
		it, err := items.Encode(items.Job{ID: jobID, State: state.JobRunning, EnvID: envID, Attempt: 1})
		Expect(err).NotTo(HaveOccurred())
		Expect(table.Create(ctx, it)).To(Succeed())
		return envID, jobID
	}

	It("reads back 50 chunks uploaded shuffled, 10 of them twice, as the original bytes, before and after compaction", func(ctx SpecContext) {
		envID, jobID := running(ctx)
		original, ups := split(50)
		sends := append(ups, ups[:10]...)
		mrand.Shuffle(len(sends), func(i, j int) { sends[i], sends[j] = sends[j], sends[i] })
		for _, u := range sends {
			Expect(svc.Append(ctx, envID, jobID, u.seq, u.offset, uint64(len(u.data)), gz(u.data))).To(Succeed())
		}
		live, err := svc.Read(ctx, jobID, 0, 1<<30)
		Expect(err).NotTo(HaveOccurred())
		Expect(bytes.Equal(live.Data, original)).To(BeTrue())
		Expect(live.Gaps).To(BeEmpty())

		Expect(svc.Compact(ctx, jobID)).To(Succeed())
		compacted, err := svc.Read(ctx, jobID, 0, 1<<30)
		Expect(err).NotTo(HaveOccurred())
		// A cursor names where a live read stopped among the chunks, so it
		// differs once the log is compacted, which also makes it final.
		Expect(live.Cursor).NotTo(BeEmpty())
		Expect(compacted.Cursor).NotTo(BeEmpty())
		Expect(compacted.Final).To(BeTrue())
		live.Cursor, compacted.Cursor, compacted.Final = "", "", false
		Expect(compacted).To(Equal(live))
		_, err = bucket.Get(ctx, logs.LogKey(jobID))
		Expect(err).NotTo(HaveOccurred(), "the compacted object exists")
	})

	It("reports a chunk never uploaded as a gap, before and after compaction", func(ctx SpecContext) {
		envID, jobID := running(ctx)
		_, ups := split(12)
		for i, u := range ups {
			if i != 6 {
				Expect(svc.Append(ctx, envID, jobID, u.seq, u.offset, uint64(len(u.data)), gz(u.data))).To(Succeed())
			}
		}
		gap := logs.Gap{Offset: ups[6].offset, End: ups[6].offset + uint64(len(ups[6].data))}
		p, err := svc.Read(ctx, jobID, 0, 1<<30)
		Expect(err).NotTo(HaveOccurred())
		Expect(p.Gaps).To(Equal([]logs.Gap{gap}))
		Expect(svc.Compact(ctx, jobID)).To(Succeed())
		p, err = svc.Read(ctx, jobID, 0, 1<<30)
		Expect(err).NotTo(HaveOccurred())
		Expect(p.Gaps).To(Equal([]logs.Gap{gap}))
	})

	It("finds chunks by sequence either side of a point, including the last sequence, and marks a log out of offset order", func(ctx SpecContext) {
		envID, jobID := running(ctx)
		st := items.Logs{Table: table}
		_, err := st.ChunkBefore(ctx, jobID, logs.MaxSequence+1)
		Expect(err).To(MatchError(logs.ErrNotFound))
		svc := *svc
		svc.MaxChunks = logs.MaxSequence
		for seq, offset := range map[uint64]uint64{2: 20, 5: 50, 9: 90, logs.MaxSequence: 200} {
			Expect(svc.Append(ctx, envID, jobID, seq, offset, 2, gz([]byte("hi")))).To(Succeed())
		}
		sequences := func(cs []logs.Chunk) []uint64 {
			var out []uint64
			for _, c := range cs {
				out = append(out, c.Sequence)
			}
			return out
		}
		from, err := st.ChunksFrom(ctx, jobID, 3, 2)
		Expect(err).NotTo(HaveOccurred())
		Expect(sequences(from)).To(Equal([]uint64{5, 9}))
		from, err = st.ChunksFrom(ctx, jobID, 6, 10)
		Expect(err).NotTo(HaveOccurred())
		Expect(sequences(from)).To(Equal([]uint64{9, logs.MaxSequence}))
		from, err = st.ChunksFrom(ctx, jobID, logs.MaxSequence+1, 10)
		Expect(err).NotTo(HaveOccurred())
		Expect(from).To(BeEmpty(), "past the last sequence, whose key sorts below it")
		for before, want := range map[uint64]uint64{5: 2, 6: 5, logs.MaxSequence: 9, logs.MaxSequence + 1: logs.MaxSequence} {
			c, err := st.ChunkBefore(ctx, jobID, before)
			Expect(err).NotTo(HaveOccurred())
			Expect(c.Sequence).To(Equal(want), "before %d", before)
		}
		_, err = st.ChunkBefore(ctx, jobID, 2)
		Expect(err).To(MatchError(logs.ErrNotFound))

		unordered, err := st.Unordered(ctx, jobID)
		Expect(err).NotTo(HaveOccurred())
		Expect(unordered).To(BeFalse())
		Expect(svc.Append(ctx, envID, jobID, 7, 0, 2, gz([]byte("XY")))).To(Succeed())
		unordered, err = st.Unordered(ctx, jobID)
		Expect(err).NotTo(HaveOccurred())
		Expect(unordered).To(BeTrue(), "sequence 7 starts before sequence 5")
		p, err := svc.Read(ctx, jobID, 0, 4)
		Expect(err).NotTo(HaveOccurred())
		Expect(string(p.Data)).To(Equal("XY"))
		Expect(p.Gaps).To(Equal([]logs.Gap{{Offset: 2, End: 4}}))
	})

	It("reads a live log page by page through cursors, as one read does", func(ctx SpecContext) {
		envID, jobID := running(ctx)
		original, ups := split(30)
		for _, u := range ups {
			Expect(svc.Append(ctx, envID, jobID, u.seq, u.offset, uint64(len(u.data)), gz(u.data))).To(Succeed())
		}
		p, err := svc.Read(ctx, jobID, 0, 700)
		Expect(err).NotTo(HaveOccurred())
		got := p.Data
		for p.Next < p.Length {
			p, err = svc.ReadFrom(ctx, jobID, p.Cursor, 700)
			Expect(err).NotTo(HaveOccurred())
			got = append(got, p.Data...)
		}
		Expect(bytes.Equal(got, original)).To(BeTrue())
	})

	It("accepts a repeat of a small and a large chunk, and refuses other bytes under a stored sequence", func(ctx SpecContext) {
		envID, jobID := running(ctx)
		_, ups := split(4)
		for _, u := range ups {
			Expect(svc.Append(ctx, envID, jobID, u.seq, u.offset, uint64(len(u.data)), gz(u.data))).To(Succeed())
		}
		for _, u := range []upload{ups[0], ups[3]} {
			Expect(svc.Append(ctx, envID, jobID, u.seq, u.offset, uint64(len(u.data)), gz(u.data))).To(Succeed())
		}
		other := bytes.ToUpper(ups[0].data)
		Expect(svc.Append(ctx, envID, jobID, ups[0].seq, 0, uint64(len(other)), gz(other))).To(MatchError(logs.ErrConflict))
	})

	It("uploads an object of several parts whole, and leaves none when the writer fails", func(ctx SpecContext) {
		key := "logs/" + unique("job") + ".log.gz"
		body := make([]byte, 2*blobs.PartSize+12345)
		_, _ = rand.Read(body)
		Expect(bucket.Upload(ctx, key, func(w io.Writer) error {
			for part := range slices.Chunk(body, 3<<20) {
				if _, err := w.Write(part); err != nil {
					return err
				}
			}
			return nil
		})).To(Succeed())
		got, err := bucket.Get(ctx, key)
		Expect(err).NotTo(HaveOccurred())
		Expect(bytes.Equal(got, body)).To(BeTrue(), "the object is the bytes written, in order")

		failed := "logs/" + unique("job") + ".log.gz"
		Expect(bucket.Upload(ctx, failed, func(w io.Writer) error {
			_, _ = w.Write(body)
			return errors.New("member unreadable")
		})).To(MatchError(ContainSubstring("member unreadable")))
		_, err = bucket.Get(ctx, failed)
		Expect(err).To(MatchError(logs.ErrNotFound))
	})

	It("compacts a log larger than an upload part through a multipart upload, and reads it back", func(ctx SpecContext) {
		envID, jobID := running(ctx)
		var original []byte
		for i := range 20 {
			data := make([]byte, 1<<20)
			_, _ = rand.Read(data)
			Expect(svc.Append(ctx, envID, jobID, uint64(i+1), uint64(len(original)), uint64(len(data)), gz(data))).To(Succeed())
			original = append(original, data...)
		}
		Expect(svc.Compact(ctx, jobID)).To(Succeed())
		p, err := svc.Read(ctx, jobID, 0, 1<<30)
		Expect(err).NotTo(HaveOccurred())
		Expect(bytes.Equal(p.Data, original)).To(BeTrue())
		p, err = svc.Read(ctx, jobID, 17<<20+5, 10)
		Expect(err).NotTo(HaveOccurred())
		Expect(p.Data).To(Equal(original[17<<20+5 : 17<<20+15]))
	})

	It("claims a log for one compaction at a time, records it only under the claim, and refuses a claim once it is compacted", func(ctx SpecContext) {
		_, jobID := running(ctx)
		st := items.Logs{Table: table}
		now := time.Now()
		Expect(st.Claim(ctx, jobID, "a", now.Add(time.Minute), now)).To(Succeed())
		Expect(st.Claim(ctx, jobID, "b", now.Add(time.Minute), now)).To(MatchError(logs.ErrBusy))
		_, err := st.Log(ctx, jobID)
		Expect(err).To(MatchError(logs.ErrNotFound), "a claimed log is still live")

		later := now.Add(2 * time.Minute)
		Expect(st.Claim(ctx, jobID, "b", later.Add(time.Minute), later)).To(Succeed(), "a lapsed claim is taken over")
		Expect(st.PutLog(ctx, jobID, "a", logs.Log{Object: "x", Index: "y"})).To(MatchError(logs.ErrBusy))
		Expect(st.PutLog(ctx, jobID, "b", logs.Log{Object: "x", Index: "y", Length: 3})).To(Succeed())
		l, err := st.Log(ctx, jobID)
		Expect(err).NotTo(HaveOccurred())
		Expect(l.Length).To(Equal(uint64(3)))
		Expect(st.Claim(ctx, jobID, "c", later.Add(time.Hour), later.Add(time.Hour))).To(MatchError(logs.ErrExists))
	})

	It("refuses to create an object that exists, so a large chunk's first body is kept", func(ctx SpecContext) {
		key := "logs/" + unique("job") + "/chunks/0000000001.gz"
		Expect(bucket.Create(ctx, key, []byte("first"))).To(Succeed())
		Expect(bucket.Create(ctx, key, []byte("second"))).To(MatchError(logs.ErrExists))
		Expect(bucket.Get(ctx, key)).To(Equal([]byte("first")))
		Expect(bucket.GetRange(ctx, key, 1, 3)).To(Equal([]byte("irs")))
	})
})

type upload struct {
	seq, offset uint64
	data        []byte
}

// split cuts a log into n chunks as the log streamer does; every seventh
// is random bytes that compress past the inline limit.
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

func gz(b []byte) []byte {
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	_, _ = zw.Write(b)
	_ = zw.Close()
	return buf.Bytes()
}

func unique(prefix string) string {
	b := make([]byte, 6)
	_, _ = rand.Read(b)
	return prefix + "-" + hex.EncodeToString(b)
}
