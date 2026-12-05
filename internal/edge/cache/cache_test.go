package cache_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"

	"github.com/buildkite/agent/v4/api"
	"github.com/buildkite/agent/v4/logger"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/log"

	"github.com/steading-ai/thresh/internal/creds"
	"github.com/steading-ai/thresh/internal/creds/credstest"
	"github.com/steading-ai/thresh/internal/creds/keys"
	"github.com/steading-ai/thresh/internal/domain/cache"
	"github.com/steading-ai/thresh/internal/domain/cache/cachetest"
	"github.com/steading-ai/thresh/internal/edge"
	edgecache "github.com/steading-ai/thresh/internal/edge/cache"
	"github.com/steading-ai/thresh/internal/edge/edgetest"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("The cache registry operations", Label(testsupport.Unit, testsupport.Req(7)), func() {
	var (
		ctx    context.Context
		svc    *creds.Service
		router *edge.Router
		tokenA string
	)

	// client is the pinned agent's own API client, whose cache calls
	// check the status, the media type and every field's JSON type.
	client := func(token string) *api.Client {
		return api.NewClient(logger.Discard, api.Config{
			Endpoint: "http://edge.invalid" + edge.Base + "/", Token: token,
			HTTPClient: &http.Client{Transport: edgetest.Transport(router, token)},
		})
	}
	jobToken := func(envID, jobID string) string {
		GinkgoHelper()
		t, err := svc.IssueJob(ctx, envID, jobID)
		Expect(err).NotTo(HaveOccurred())
		return t
	}
	// raw sends body to path and returns the recorded answer.
	raw := func(method, path, token, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, edge.Base+path, strings.NewReader(body))
		req.Header.Set("Authorization", "Token "+token)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		return rec
	}
	// m and o are a mandatory and an optional key part.
	m := func(v string) api.CacheKeyPart { return api.CacheKeyPart{Value: v, Mandatory: true} }
	o := func(v string) api.CacheKeyPart { return api.CacheKeyPart{Value: v} }
	digest := strings.Repeat("ab", 32)
	// save creates and commits an entry through the agent's client.
	save := func(token string, paths []string, k []api.CacheKeyPart) string {
		GinkgoHelper()
		c := client(token)
		created, _, err := c.CacheEntryCreate(ctx, "~", api.CacheEntryCreateReq{
			TargetPaths: paths, CacheKey: k, Platform: "linux/arm64",
			Blobs: []api.CacheBlob{{Digest: api.CacheDigest{Algorithm: "sha256", Value: digest}, FileSize: 42, Compression: "zip"}},
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(created.UploadID).NotTo(BeEmpty())
		Expect(created.RetentionDays).To(BeEquivalentTo(7))
		_, _, err = c.CacheEntryCommit(ctx, "~", api.CacheEntryCommitReq{UploadID: created.UploadID, Stats: &api.CacheStats{Backend: "s3", TotalMs: 1}})
		Expect(err).NotTo(HaveOccurred())
		return created.UploadID
	}
	// isJSONMiss checks rec is the exact miss.
	isJSONMiss := func(rec *httptest.ResponseRecorder) {
		GinkgoHelper()
		Expect(rec.Code).To(Equal(http.StatusNotFound))
		Expect(rec.Header().Get("Content-Type")).To(Equal("application/json"))
		Expect(rec.Body.String()).To(HavePrefix(`{"message":"Cache entry not found"`))
	}

	BeforeEach(func() {
		testsupport.ForbidNetwork()
		ctx = context.Background()
		local, err := keys.OpenLocal(filepath.Join(GinkgoT().TempDir(), "signing.pem"))
		Expect(err).NotTo(HaveOccurred())
		svc = &creds.Service{Records: credstest.NewRecords(), Keys: local, SigningKey: local.ID()}
		store := cachetest.NewStore()
		store.AddJob(cache.Job{ID: "job-a", PipelineID: "pipe-a", PipelineSlug: "app", ClusterID: "cl-1"})
		store.AddJob(cache.Job{ID: "job-b", PipelineID: "pipe-b", PipelineSlug: "other", ClusterID: "cl-1"})
		router = edge.New(edge.Options{Credentials: svc, Log: log.Discard()})
		edgecache.Register(router, edgecache.Options{Log: log.Discard(), Cache: &cache.Service{Store: store}})
		tokenA = jobToken("env-a", "job-a")
	})

	It("answers cache.registry.get with the agent-managed store, for ~ and nothing else", Label(testsupport.Op("cache.registry.get")), func() {
		reg, resp, err := client(tokenA).CacheRegistry(ctx, "~")
		Expect(err).NotTo(HaveOccurred())
		Expect(resp.StatusCode).To(Equal(http.StatusOK))
		Expect(reg.Store).To(Equal("agent_managed"))
		_, _, err = client(tokenA).CacheRegistry(ctx, "elsewhere")
		Expect(err).To(HaveOccurred())
		rec := raw(http.MethodGet, "/cache_registries/elsewhere", tokenA, "")
		Expect(rec.Code).To(Equal(http.StatusNotFound))
		Expect(rec.Body.String()).To(Equal(`{"message":"Cache registry not found"}`))
	})

	It("answers cache.entry.peek's miss with the exact 404, then 200 once committed", Label(testsupport.Op("cache.entry.peek")), func() {
		req := api.CacheEntryPeekReq{TargetPaths: []string{"node_modules"}, CacheKey: []api.CacheKeyPart{m("deps")}}
		_, exists, _, err := client(tokenA).CacheEntryPeekExists(ctx, "~", req)
		Expect(err).NotTo(HaveOccurred())
		Expect(exists).To(BeFalse())
		isJSONMiss(raw(http.MethodPost, "/cache_registries/~/peek", tokenA, `{"target_paths":["node_modules"],"cache_key":[{"value":"deps","mandatory":true}]}`))
		save(tokenA, req.TargetPaths, req.CacheKey)
		_, exists, resp, err := client(tokenA).CacheEntryPeekExists(ctx, "~", req)
		Expect(err).NotTo(HaveOccurred())
		Expect(exists).To(BeTrue())
		Expect(resp.StatusCode).To(Equal(http.StatusOK))
	})

	It("answers cache.entry.create with an upload ID that cache.entry.commit accepts, twice", Label(testsupport.Op("cache.entry.create"), testsupport.Op("cache.entry.commit"), testsupport.Req(8)), func() {
		id := save(tokenA, []string{"vendor"}, []api.CacheKeyPart{m("gems")})
		for range 2 {
			rec := raw(http.MethodPut, "/cache_registries/~/commit", tokenA, `{"upload_id":"`+id+`","stats":{"anything":[1,2]}}`)
			Expect(rec.Code).To(Equal(http.StatusOK))
			Expect(rec.Header().Get("Content-Type")).To(Equal("application/json"))
		}
		rec := raw(http.MethodPut, "/cache_registries/~/commit", tokenA, `{"upload_id":"unknown"}`)
		Expect(rec.Code).To(Equal(http.StatusNotFound))
		Expect(rec.Header().Get("Content-Type")).To(Equal("application/json"))
	})

	It("answers cache.entry.retrieve with an exact hit, a fallback hit naming the stored key, and the exact miss", Label(testsupport.Op("cache.entry.retrieve")), func() {
		paths := []string{"node_modules"}
		upload := save(tokenA, paths, []api.CacheKeyPart{m("deps-v1"), o("old")})
		c := client(tokenA)
		hit, found, resp, err := c.CacheEntryRetrieve(ctx, "~", api.CacheEntryRetrieveReq{TargetPaths: paths, CacheKey: []api.CacheKeyPart{m("deps-v1"), o("old")}})
		Expect(err).NotTo(HaveOccurred())
		Expect(found).To(BeTrue())
		Expect(resp.StatusCode).To(Equal(http.StatusOK))
		Expect(hit.Fallback).To(BeFalse())
		Expect(hit.Blobs[0].Digest).To(Equal(api.CacheDigest{Algorithm: "sha256", Value: digest}))
		Expect(hit.Store).To(Equal("agent_managed"))
		Expect(hit.UploadID).To(Equal(upload))
		Expect(hit.Scopes).To(Equal(map[string]string{"pipeline": "app"}))
		Expect(hit.ExpiresAt.IsZero()).To(BeFalse())

		hit, found, _, err = c.CacheEntryRetrieve(ctx, "~", api.CacheEntryRetrieveReq{TargetPaths: paths, CacheKey: []api.CacheKeyPart{m("deps-v1"), o("new")}})
		Expect(err).NotTo(HaveOccurred())
		Expect(found).To(BeTrue())
		Expect(hit.Fallback).To(BeTrue())
		Expect(hit.CacheKey).To(Equal([]api.CacheKeyPart{m("deps-v1"), o("old")}))
		Expect(hit.RestoreDiagnostics.Attempts).To(HaveLen(2))

		miss, found, _, err := c.CacheEntryRetrieve(ctx, "~", api.CacheEntryRetrieveReq{TargetPaths: paths, CacheKey: []api.CacheKeyPart{m("deps-v2")}})
		Expect(err).NotTo(HaveOccurred())
		Expect(found).To(BeFalse())
		Expect(miss.RestoreDiagnostics.Attempts).To(HaveLen(1))
		isJSONMiss(raw(http.MethodPost, "/cache_registries/~/retrieve", tokenA, `{"target_paths":["x"],"cache_key":[{"value":"y","mandatory":true}]}`))
	})

	It("answers cache.entry.expire idempotently, honouring the upload ID", Label(testsupport.Op("cache.entry.expire")), func() {
		paths, k := []string{"target"}, []api.CacheKeyPart{m("cargo")}
		upload := save(tokenA, paths, k)
		c := client(tokenA)
		out, _, err := c.CacheEntryExpire(ctx, "~", api.CacheEntryExpireReq{TargetPaths: paths, CacheKey: k, UploadID: "another"})
		Expect(err).NotTo(HaveOccurred())
		Expect(out.Existed).To(BeFalse())
		for _, want := range []bool{true, false} {
			out, _, err = c.CacheEntryExpire(ctx, "~", api.CacheEntryExpireReq{TargetPaths: paths, CacheKey: k, UploadID: upload, Scopes: map[string]string{"pipeline": "app"}})
			Expect(err).NotTo(HaveOccurred())
			Expect(out.Existed).To(Equal(want))
		}
	})

	It("answers cache.entry.confirm with success, present or not", Label(testsupport.Op("cache.entry.confirm")), func() {
		paths, k := []string{"target"}, []api.CacheKeyPart{m("cargo")}
		upload := save(tokenA, paths, k)
		for _, id := range []string{upload, upload, "gone"} {
			_, resp, err := client(tokenA).CacheEntryConfirm(ctx, "~", api.CacheEntryConfirmReq{TargetPaths: paths, CacheKey: k, UploadID: id})
			Expect(err).NotTo(HaveOccurred())
			Expect(resp.StatusCode).To(Equal(http.StatusOK))
		}
	})

	It("answers every refusal below 500 with JSON", func() {
		for _, path := range []string{"/peek", "/retrieve", "/expire", "/confirm"} {
			rec := raw(http.MethodPost, "/cache_registries/~"+path, tokenA, "not json")
			Expect(rec.Code).To(Equal(http.StatusBadRequest))
			Expect(rec.Header().Get("Content-Type")).To(Equal("application/json"))
			rec = raw(http.MethodPost, "/cache_registries/~"+path, tokenA, `{"target_paths":[],"cache_key":[]}`)
			Expect(rec.Code).To(Equal(http.StatusBadRequest), path)
			Expect(rec.Header().Get("Content-Type")).To(Equal("application/json"))
		}
	})

	Describe("isolation", Label(testsupport.Req(25)), func() {
		It("answers another pipeline's job a miss, never the entry", func() {
			paths, k := []string{"node_modules"}, []api.CacheKeyPart{m("deps")}
			save(tokenA, paths, k)
			tokenB := jobToken("env-b", "job-b")
			_, found, _, err := client(tokenB).CacheEntryRetrieve(ctx, "~", api.CacheEntryRetrieveReq{TargetPaths: paths, CacheKey: k})
			Expect(err).NotTo(HaveOccurred())
			Expect(found).To(BeFalse())
			_, exists, _, err := client(tokenB).CacheEntryPeekExists(ctx, "~", api.CacheEntryPeekReq{TargetPaths: paths, CacheKey: k})
			Expect(err).NotTo(HaveOccurred())
			Expect(exists).To(BeFalse())
			out, _, err := client(tokenB).CacheEntryExpire(ctx, "~", api.CacheEntryExpireReq{TargetPaths: paths, CacheKey: k})
			Expect(err).NotTo(HaveOccurred())
			Expect(out.Existed).To(BeFalse())
		})
		It("refuses a finished job's token with 401", func() {
			Expect(svc.RevokeJobToken(ctx, "env-a", "job-a")).To(Succeed())
			rec := raw(http.MethodPost, "/cache_registries/~/retrieve", tokenA, `{"target_paths":["x"],"cache_key":[{"value":"y","mandatory":true}]}`)
			Expect(rec.Code).To(Equal(http.StatusUnauthorized))
		})
	})

	It("answers no message that ends in a suffix the agent retries on", func() {
		suffixes := []string{
			"connection refused", "connection reset by peer", "connection timed out", "operation timed out",
			"no such host", "remote error: handshake failure", "unexpected EOF", "EOF", "http2: client connection lost",
		}
		for _, m := range edgecache.Messages {
			for _, s := range suffixes {
				Expect(strings.HasSuffix(m, s)).To(BeFalse(), "%q ends in %q", m, s)
			}
		}
	})
})
