package integration_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"encoding/hex"
	mrand "math/rand/v2"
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
