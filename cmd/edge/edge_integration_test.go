package main

import (
	"bytes"
	"compress/gzip"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/adapters/blobs"
	"github.com/steading-ai/thresh/internal/adapters/kms"
	"github.com/steading-ai/thresh/internal/creds"
	"github.com/steading-ai/thresh/internal/domain/artifact"
	"github.com/steading-ai/thresh/internal/domain/job"
	"github.com/steading-ai/thresh/internal/domain/logs"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

// wiredEdge is the edge's router, built as main builds it, served
// against the stack, with the stores a spec checks it through.
type wiredEdge struct {
	srv    *httptest.Server
	table  *store.Table
	tokens *creds.Service
	s      settings
}

// wire builds and serves the edge against the stack with profiles'
// services running.
func wire(ctx SpecContext, profiles ...string) wiredEdge {
	GinkgoHelper()
	return wireWith(ctx, nil, profiles...)
}

// wireWith is wire with adjust applied to the edge's settings, when not
// nil, before they are checked.
func wireWith(ctx SpecContext, adjust func(*settings), profiles ...string) wiredEdge {
	GinkgoHelper()
	e := stack.Use(ctx, profiles...)
	for _, kv := range e.Env() {
		k, v, _ := strings.Cut(kv, "=")
		GinkgoT().Setenv(k, v)
	}
	keyFile := filepath.Join(GinkgoT().TempDir(), "signing.pem")
	s := settings{
		Table: defs.Thresh.Name, KeyFile: keyFile, MaxBody: 10 << 20, Organization: "thresh",
		PingInterval: 10, Heartbeat: 60, JobStatus: 5, ChunksInterval: 1,
		ChunksMaxSize: job.ChunksMaxSizeBytes, LogMaxSize: 1 << 30, Bucket: defs.Store.Name, S3PathStyle: true,
		ArtifactExpiry: 3600, ArtifactThreshold: artifact.DefaultThreshold, ArtifactPartSize: artifact.DefaultPartSize,
		ArtifactRetention: defs.Artifacts.Days, TimeoutMinute: 60,
	}
	if adjust != nil {
		adjust(&s)
	}
	Expect(check(s)).To(Succeed())
	router, err := build(ctx, s)
	Expect(err).NotTo(HaveOccurred())
	w := wiredEdge{srv: httptest.NewServer(router), s: s}
	DeferCleanup(w.srv.Close)

	w.table, err = store.Open(ctx, store.Options{Table: s.Table})
	Expect(err).NotTo(HaveOccurred())
	signing, signingKey, err := kms.Signing(ctx, nil, keyFile)
	Expect(err).NotTo(HaveOccurred())
	w.tokens = &creds.Service{Records: items.Credentials{Table: w.table}, Keys: signing, SigningKey: signingKey}
	return w
}

var _ = Describe("The wired edge against the stack", Ordered, Label(testsupport.Integration, testsupport.Req(10), testsupport.Op("logs.chunk.upload")), func() {
	var (
		srv     *httptest.Server
		tokens  *creds.Service
		table   *store.Table
		service *logs.Service
	)

	BeforeAll(func(ctx SpecContext) {
		w := wire(ctx)
		srv, tokens, table = w.srv, w.tokens, w.table
		bucket, err := blobs.Open(ctx, w.s.Bucket, true, "")
		Expect(err).NotTo(HaveOccurred())
		service = &logs.Service{Store: items.Logs{Table: table}, Blobs: bucket}
	})

	It("stores a small and a large chunk uploaded through logs.chunk.upload, and reads them back in order", func(ctx SpecContext) {
		id := make([]byte, 8)
		_, _ = rand.Read(id)
		envID, jobID := "env-"+hex.EncodeToString(id), "job-"+hex.EncodeToString(id)
		it, err := items.Encode(items.Job{ID: jobID, State: state.JobRunning, EnvID: envID, Attempt: 1})
		Expect(err).NotTo(HaveOccurred())
		Expect(table.Create(ctx, it)).To(Succeed())
		token, err := tokens.IssueJob(ctx, envID, jobID)
		Expect(err).NotTo(HaveOccurred())

		small := []byte("small line\n")
		large := make([]byte, 64<<10)
		_, _ = rand.Read(large)
		send := func(seq, offset int, data []byte) int {
			GinkgoHelper()
			var body bytes.Buffer
			zw := gzip.NewWriter(&body)
			_, _ = zw.Write(data)
			Expect(zw.Close()).To(Succeed())
			url := fmt.Sprintf("%s/v3/jobs/%s/chunks?sequence=%d&offset=%d&size=%d", srv.URL, jobID, seq, offset, len(data))
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, &body)
			Expect(err).NotTo(HaveOccurred())
			req.Header.Set("Authorization", "Token "+token)
			req.Header.Set("Content-Encoding", "gzip")
			resp, err := http.DefaultClient.Do(req)
			Expect(err).NotTo(HaveOccurred())
			_ = resp.Body.Close()
			return resp.StatusCode
		}
		Expect(send(2, len(small), large)).To(Equal(http.StatusCreated))
		Expect(send(1, 0, small)).To(Equal(http.StatusCreated))

		p, err := service.Read(ctx, jobID, 0, 1<<20)
		Expect(err).NotTo(HaveOccurred())
		Expect(bytes.Equal(p.Data, append(append([]byte{}, small...), large...))).To(BeTrue())
		Expect(p.Gaps).To(BeEmpty())
		_, err = service.Blobs.Get(ctx, logs.ChunkKey(jobID, 2))
		Expect(err).NotTo(HaveOccurred(), "the large chunk went to the bucket")
	})
})
