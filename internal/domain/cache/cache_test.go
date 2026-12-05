package cache_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/cache"
	"github.com/steading-ai/thresh/internal/domain/cache/cachetest"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("The cache registry", Label(testsupport.Unit, testsupport.Req(7)), func() {
	var (
		ctx   context.Context
		store *cachetest.Store
		svc   *cache.Service
		now   time.Time
	)
	// m and o are a mandatory and an optional key part.
	m := func(v string) cache.KeyPart { return cache.KeyPart{Value: v, Mandatory: true} }
	o := func(v string) cache.KeyPart { return cache.KeyPart{Value: v} }
	addr := func(k []cache.KeyPart, paths ...string) cache.Address {
		return cache.Address{Paths: paths, Key: k}
	}
	digest := func(c byte) string { return strings.Repeat(string(c), 64) }
	// save creates and commits an entry for jobID at a with the digest of c.
	save := func(jobID string, a cache.Address, c byte) cache.Upload {
		GinkgoHelper()
		u, err := svc.Create(ctx, jobID, "~", cache.Create{
			Address: a, Platform: "linux/arm64",
			Blobs: []cache.Blob{{Algorithm: "sha256", Digest: digest(c), FileSize: 10, Compression: "zip"}},
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(svc.Commit(ctx, jobID, "~", u.ID)).To(Succeed())
		return u
	}

	BeforeEach(func() {
		ctx = context.Background()
		now = time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
		store = cachetest.NewStore()
		store.AddJob(cache.Job{ID: "job-a", PipelineID: "pipe-a", PipelineSlug: "app", ClusterID: "cl-1"})
		store.AddJob(cache.Job{ID: "job-a2", PipelineID: "pipe-a", PipelineSlug: "app", ClusterID: "cl-1"})
		store.AddJob(cache.Job{ID: "job-b", PipelineID: "pipe-b", PipelineSlug: "other", ClusterID: "cl-1"})
		svc = &cache.Service{Store: store, Now: func() time.Time { return now }}
	})

	Describe("registries", Label(testsupport.Op("cache.registry.get")), func() {
		It("resolves ~ and default to the job's cluster's default registry, with the agent-managed store", func() {
			for _, slug := range []string{"~", "default"} {
				r, err := svc.Registry(ctx, "job-a", slug)
				Expect(err).NotTo(HaveOccurred())
				Expect(r).To(Equal(cache.Registry{UUID: "cl-1/default", Name: "default", Store: "agent_managed"}))
			}
		})
		It("knows no other registry", func() {
			_, err := svc.Registry(ctx, "job-a", "shared")
			Expect(err).To(MatchError(cache.ErrRegistryNotFound))
		})
	})

	Describe("create and commit", Label(testsupport.Op("cache.entry.create"), testsupport.Op("cache.entry.commit")), func() {
		It("shows an entry only once it is committed", func() {
			a := addr([]cache.KeyPart{m("deps"), m("v1"), o("abc")}, "node_modules")
			u, err := svc.Create(ctx, "job-a", "~", cache.Create{Address: a, Blobs: []cache.Blob{{Algorithm: "sha256", Digest: digest('a'), FileSize: 3, Compression: "zip"}}})
			Expect(err).NotTo(HaveOccurred())
			Expect(u.ID).NotTo(BeEmpty())
			_, err = svc.Peek(ctx, "job-a", "~", a)
			Expect(err).To(MatchError(cache.ErrEntryNotFound))
			Expect(svc.Commit(ctx, "job-a", "~", u.ID)).To(Succeed())
			e, err := svc.Peek(ctx, "job-a", "~", a)
			Expect(err).NotTo(HaveOccurred())
			Expect(e.Digest).To(Equal(digest('a')))
			Expect(e.ExpiresAt).To(Equal(now.Add(cache.DefaultRetention)))
		})
		It("answers a repeated commit of one upload with success, changing nothing", Label(testsupport.Req(8)), func() {
			a := addr([]cache.KeyPart{m("deps")}, "vendor")
			u := save("job-a", a, 'a')
			later := save("job-a", a, 'b')
			Expect(svc.Commit(ctx, "job-a", "~", u.ID)).To(Succeed())
			e, err := svc.Peek(ctx, "job-a", "~", a)
			Expect(err).NotTo(HaveOccurred())
			Expect(e.UploadID).To(Equal(later.ID))
		})
		It("lets one of two concurrent commits of one upload write, and both succeed", Label(testsupport.Req(8)), func() {
			a := addr([]cache.KeyPart{m("deps")}, "vendor")
			u, err := svc.Create(ctx, "job-a", "~", cache.Create{Address: a, Blobs: []cache.Blob{{Algorithm: "sha256", Digest: digest('c')}}})
			Expect(err).NotTo(HaveOccurred())
			fired := false
			store.BeforeCommit = func() {
				if !fired {
					fired = true
					Expect(svc.Commit(ctx, "job-a", "~", u.ID)).To(Succeed())
				}
			}
			Expect(svc.Commit(ctx, "job-a", "~", u.ID)).To(Succeed())
			Expect(store.Entries()).To(HaveLen(1))
		})
		It("fails a commit that wrote nothing, so the agent retries it", func() {
			a := addr([]cache.KeyPart{m("deps")}, "vendor")
			u, err := svc.Create(ctx, "job-a", "~", cache.Create{Address: a, Blobs: []cache.Blob{{Algorithm: "sha256", Digest: digest('c')}}})
			Expect(err).NotTo(HaveOccurred())
			store.CommitErr = fmt.Errorf("lost the upload's condition: %w", cache.ErrConflict)
			Expect(svc.Commit(ctx, "job-a", "~", u.ID)).To(MatchError(cache.ErrConflict), "the upload is still uncommitted")
			store.CommitErr = errors.New("throttled")
			Expect(svc.Commit(ctx, "job-a", "~", u.ID)).To(MatchError("throttled"))
			Expect(svc.Commit(ctx, "job-a", "~", u.ID)).To(Succeed())
			Expect(store.Entries()).To(HaveLen(1))
		})
		It("makes a new upload for each create, and lets the last commit win", func() {
			a := addr([]cache.KeyPart{m("deps")}, "vendor")
			first := save("job-a", a, 'a')
			second := save("job-a2", a, 'b')
			Expect(second.ID).NotTo(Equal(first.ID))
			e, err := svc.Peek(ctx, "job-a", "~", a)
			Expect(err).NotTo(HaveOccurred())
			Expect(e.Digest).To(Equal(digest('b')))
		})
		It("refuses a commit of another pipeline's upload, or one past its lifetime, as an unknown upload", Label(testsupport.Req(25)), func() {
			u, err := svc.Create(ctx, "job-a", "~", cache.Create{Address: addr([]cache.KeyPart{{Value: "k", Mandatory: true}}, "p"), Blobs: []cache.Blob{{Algorithm: "sha256", Digest: digest('a')}}})
			Expect(err).NotTo(HaveOccurred())
			Expect(svc.Commit(ctx, "job-b", "~", u.ID)).To(MatchError(cache.ErrUploadNotFound))
			Expect(svc.Commit(ctx, "job-a", "~", "no-such-upload")).To(MatchError(cache.ErrUploadNotFound))
			now = now.Add(cache.UploadLifetime)
			Expect(svc.Commit(ctx, "job-a", "~", u.ID)).To(MatchError(cache.ErrUploadNotFound))
		})
		DescribeTable("refuses a create that breaks a rule",
			func(c cache.Create) {
				_, err := svc.Create(ctx, "job-a", "~", c)
				Expect(err).To(MatchError(cache.ErrInvalid))
			},
			Entry("no target paths", cache.Create{Address: addr([]cache.KeyPart{{Value: "k", Mandatory: true}}), Blobs: []cache.Blob{{Algorithm: "sha256", Digest: strings.Repeat("a", 64)}}}),
			Entry("no key", cache.Create{Address: addr(nil, "p"), Blobs: []cache.Blob{{Algorithm: "sha256", Digest: strings.Repeat("a", 64)}}}),
			Entry("two blobs", cache.Create{Address: addr([]cache.KeyPart{{Value: "k", Mandatory: true}}, "p"), Blobs: []cache.Blob{{Algorithm: "sha256", Digest: strings.Repeat("a", 64)}, {Algorithm: "sha256", Digest: strings.Repeat("b", 64)}}}),
			Entry("an uppercase digest", cache.Create{Address: addr([]cache.KeyPart{{Value: "k", Mandatory: true}}, "p"), Blobs: []cache.Blob{{Algorithm: "sha256", Digest: strings.Repeat("A", 64)}}}),
			Entry("another algorithm", cache.Create{Address: addr([]cache.KeyPart{{Value: "k", Mandatory: true}}, "p"), Blobs: []cache.Blob{{Algorithm: "md5", Digest: strings.Repeat("a", 64)}}}),
			Entry("too many key parts", cache.Create{Address: addr(make([]cache.KeyPart, cache.MaxParts+1), "p"), Blobs: []cache.Blob{{Algorithm: "sha256", Digest: strings.Repeat("a", 64)}}}),
			Entry("an empty target path", cache.Create{Address: addr([]cache.KeyPart{{Value: "k", Mandatory: true}}, ""), Blobs: []cache.Blob{{Algorithm: "sha256", Digest: strings.Repeat("a", 64)}}}),
		)
	})

	Describe("addresses", Label(testsupport.Op("cache.entry.peek")), func() {
		It("treats target paths as a set and ignores the mandatory flags", func() {
			save("job-a", addr([]cache.KeyPart{m("deps"), o("v1")}, "b", "a"), 'a')
			_, err := svc.Peek(ctx, "job-a", "~", addr([]cache.KeyPart{m("deps"), m("v1")}, "a", "b", "a"))
			Expect(err).NotTo(HaveOccurred())
		})
		It("matches peek exactly, never by fallback", func() {
			save("job-a", addr([]cache.KeyPart{m("deps"), o("old")}, "node_modules"), 'a')
			_, err := svc.Peek(ctx, "job-a", "~", addr([]cache.KeyPart{m("deps"), o("new")}, "node_modules"))
			Expect(err).To(MatchError(cache.ErrEntryNotFound))
		})
		It("keeps pipelines apart, even in one cluster", Label(testsupport.Req(25)), func() {
			a := addr([]cache.KeyPart{m("deps")}, "node_modules")
			save("job-a", a, 'a')
			_, err := svc.Peek(ctx, "job-a2", "~", a)
			Expect(err).NotTo(HaveOccurred(), "another job of the pipeline")
			_, err = svc.Peek(ctx, "job-b", "~", a)
			Expect(err).To(MatchError(cache.ErrEntryNotFound))
			_, _, err = svc.Retrieve(ctx, "job-b", "~", a)
			Expect(err).To(MatchError(cache.ErrEntryNotFound))
		})
		It("hides an entry past its retention", func() {
			a := addr([]cache.KeyPart{m("deps")}, "node_modules")
			save("job-a", a, 'a')
			now = now.Add(cache.DefaultRetention)
			_, err := svc.Peek(ctx, "job-a", "~", a)
			Expect(err).To(MatchError(cache.ErrEntryNotFound))
		})
	})

	Describe("retrieve", Label(testsupport.Op("cache.entry.retrieve")), func() {
		It("hits the exact entry, not as a fallback", func() {
			a := addr([]cache.KeyPart{m("deps"), m("v1"), o("abc")}, "node_modules")
			save("job-a", a, 'a')
			hit, search, err := svc.Retrieve(ctx, "job-a", "~", a)
			Expect(err).NotTo(HaveOccurred())
			Expect(hit.Fallback).To(BeFalse())
			Expect(hit.Digest).To(Equal(digest('a')))
			Expect(search.Attempts).To(Equal([]cache.Attempt{{Values: []string{"deps", "v1", "abc"}, Outcome: cache.OutcomeHit}}))
		})
		It("falls back over the optional parts to the most recently committed entry, answering its own key", func() {
			save("job-a", addr([]cache.KeyPart{m("deps-v1"), o("older")}, "node_modules"), 'a')
			now = now.Add(time.Minute)
			save("job-a", addr([]cache.KeyPart{m("deps-v1"), o("old")}, "node_modules"), 'b')
			now = now.Add(time.Minute)
			save("job-a", addr([]cache.KeyPart{m("deps-v2"), o("old")}, "node_modules"), 'c')
			save("job-a", addr([]cache.KeyPart{m("deps-v1"), o("old")}, "vendor"), 'd')
			hit, search, err := svc.Retrieve(ctx, "job-a", "~", addr([]cache.KeyPart{m("deps-v1"), o("new")}, "node_modules"))
			Expect(err).NotTo(HaveOccurred())
			Expect(hit.Fallback).To(BeTrue())
			Expect(hit.Values()).To(Equal([]string{"deps-v1", "old"}))
			Expect(hit.Digest).To(Equal(digest('b')))
			Expect(search.Attempts).To(Equal([]cache.Attempt{
				{Values: []string{"deps-v1", "new"}, Outcome: cache.OutcomeMiss},
				{Values: []string{"deps-v1"}, Outcome: cache.OutcomeHit},
			}))
		})
		It("stops with its budget exhausted, and no hit, at a length with more candidates than it reads", func() {
			for i := range cache.MaxCandidates + 1 {
				save("job-a", addr([]cache.KeyPart{m("deps"), o(fmt.Sprint(i))}, "node_modules"), 'a')
			}
			_, search, err := svc.Retrieve(ctx, "job-a", "~", addr([]cache.KeyPart{m("deps"), o("new")}, "node_modules"))
			Expect(err).To(MatchError(cache.ErrEntryNotFound))
			Expect(search.BudgetExhausted).To(BeTrue())
			Expect(search.Attempts).To(Equal([]cache.Attempt{
				{Values: []string{"deps", "new"}, Outcome: cache.OutcomeMiss},
				{Values: []string{"deps"}, Outcome: cache.OutcomeMiss},
			}))
		})
		It("doesn't spend its budget on expired entries the table hasn't removed yet", func() {
			for i := range cache.MaxCandidates {
				save("job-a", addr([]cache.KeyPart{m("deps"), o(fmt.Sprint(i))}, "node_modules"), 'a')
			}
			now = now.Add(cache.DefaultRetention)
			save("job-a", addr([]cache.KeyPart{m("deps"), o("live")}, "node_modules"), 'b')
			hit, search, err := svc.Retrieve(ctx, "job-a", "~", addr([]cache.KeyPart{m("deps"), o("new")}, "node_modules"))
			Expect(err).NotTo(HaveOccurred())
			Expect(search.BudgetExhausted).To(BeFalse())
			Expect(hit.Digest).To(Equal(digest('b')))
		})
		It("never drops a mandatory part", func() {
			save("job-a", addr([]cache.KeyPart{m("deps"), o("x")}, "node_modules"), 'a')
			_, search, err := svc.Retrieve(ctx, "job-a", "~", addr([]cache.KeyPart{m("deps"), m("y")}, "node_modules"))
			Expect(err).To(MatchError(cache.ErrEntryNotFound))
			Expect(search.Attempts).To(HaveLen(1))
		})
	})

	Describe("expire", Label(testsupport.Op("cache.entry.expire")), func() {
		It("removes the entry only for its own upload ID, and reports whether it did", func() {
			a := addr([]cache.KeyPart{m("deps")}, "node_modules")
			old := save("job-a", a, 'a')
			current := save("job-a", a, 'b')
			Expect(svc.Expire(ctx, "job-a", "~", a, old.ID)).To(BeFalse())
			_, err := svc.Peek(ctx, "job-a", "~", a)
			Expect(err).NotTo(HaveOccurred(), "the re-saved entry survives")
			Expect(svc.Expire(ctx, "job-a", "~", a, current.ID)).To(BeTrue())
			Expect(svc.Expire(ctx, "job-a", "~", a, current.ID)).To(BeFalse(), "a repeated expire")
		})
		It("expires unconditionally without an upload ID, and never another pipeline's entry", Label(testsupport.Req(25)), func() {
			a := addr([]cache.KeyPart{m("deps")}, "node_modules")
			save("job-a", a, 'a')
			Expect(svc.Expire(ctx, "job-b", "~", a, "")).To(BeFalse())
			Expect(svc.Expire(ctx, "job-a", "~", a, "")).To(BeTrue())
		})
	})

	Describe("confirm", Label(testsupport.Op("cache.entry.confirm")), func() {
		It("refreshes retention for its own upload ID only", func() {
			a := addr([]cache.KeyPart{m("deps")}, "node_modules")
			u := save("job-a", a, 'a')
			now = now.Add(24 * time.Hour)
			Expect(svc.Confirm(ctx, "job-a", "~", a, "another-upload")).To(Succeed())
			e, err := svc.Peek(ctx, "job-a", "~", a)
			Expect(err).NotTo(HaveOccurred())
			Expect(e.ExpiresAt).To(Equal(now.Add(-24 * time.Hour).Add(cache.DefaultRetention)))
			Expect(svc.Confirm(ctx, "job-a", "~", a, u.ID)).To(Succeed())
			e, err = svc.Peek(ctx, "job-a", "~", a)
			Expect(err).NotTo(HaveOccurred())
			Expect(e.ExpiresAt).To(Equal(now.Add(cache.DefaultRetention)))
		})
		It("succeeds for an entry that is gone", func() {
			Expect(svc.Confirm(ctx, "job-a", "~", addr([]cache.KeyPart{m("none")}, "p"), "u")).To(Succeed())
		})
	})
})
