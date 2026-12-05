package e2e_test

import (
	"encoding/json"
	"io"
	"net/http"
	"regexp"
	"slices"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// cacheCall is one cache registry request the recorder saw, decoded as
// far as the specs read it.
type cacheCall struct {
	Op       string `json:"op"`
	Status   int    `json:"status"`
	Request  cacheBody
	Response cacheBody
}

// cacheBody holds the fields of cache requests and answers the specs
// read.
type cacheBody struct {
	TargetPaths []string `json:"target_paths"`
	Blobs       []struct {
		Digest struct {
			Value string `json:"value"`
		} `json:"digest"`
	} `json:"blobs"`
	CacheKey []struct {
		Value string `json:"value"`
	} `json:"cache_key"`
	Fallback bool `json:"fallback"`
	Existed  bool `json:"existed"`
	UploadID string
}

func (c *cacheCall) UnmarshalJSON(b []byte) error {
	var raw struct {
		Op       string          `json:"op"`
		Status   int             `json:"status"`
		Request  json.RawMessage `json:"request"`
		Response json.RawMessage `json:"response"`
	}
	if err := json.Unmarshal(b, &raw); err != nil {
		return err
	}
	c.Op, c.Status = raw.Op, raw.Status
	for _, p := range []struct {
		raw json.RawMessage
		to  *cacheBody
	}{{raw.Request, &c.Request}, {raw.Response, &c.Response}} {
		if len(p.raw) == 0 || string(p.raw) == "null" {
			continue
		}
		if err := json.Unmarshal(p.raw, p.to); err != nil {
			return err
		}
		var id struct {
			UploadID string `json:"upload_id"`
		}
		_ = json.Unmarshal(p.raw, &id)
		p.to.UploadID = id.UploadID
	}
	return nil
}

// cacheCalls are the recorded calls of op whose request or answer names
// target path.
func cacheCalls(ctx SpecContext, op, path string) []cacheCall {
	var out []cacheCall
	for _, c := range recorded[cacheCall](ctx, cacheFile) {
		if c.Op == op && (slices.Contains(c.Request.TargetPaths, path) || slices.Contains(c.Response.TargetPaths, path)) {
			out = append(out, c)
		}
	}
	return out
}

// mustPass checks a build passed, showing its job's log when it didn't.
func mustPass(ctx SpecContext, file string) string {
	GinkgoHelper()
	b := submit(ctx, file)
	log := string(output(ctx, onlyJob(b).ID))
	Expect(b.State).To(Equal("passed"), "%s's log:\n%s", file, log)
	return log
}

// motoAuth names the stack's example key, which is all of a request's
// Authorization header Moto reads: it checks no signature
// (docs/local-limitations.md).
var motoAuth = "AWS4-HMAC-SHA256 Credential=" + devstack.AccessKeyID + "/20260101/" + devstack.Region + "/s3/aws4_request, SignedHeaders=host, Signature=0"

// deleteCacheBlob deletes the archive named digest from the cache bucket
// in Moto.
func deleteCacheBlob(ctx SpecContext, digest string) {
	GinkgoHelper()
	bucket := s.Endpoints.STS + "/" + defs.Cache.Name
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, bucket+"?list-type=2", nil)
	Expect(err).NotTo(HaveOccurred())
	req.Header.Set("Authorization", motoAuth)
	resp, err := http.DefaultClient.Do(req)
	Expect(err).NotTo(HaveOccurred())
	listing, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	Expect(err).NotTo(HaveOccurred())
	m := regexp.MustCompile(`<Key>([^<]*/` + digest + `)</Key>`).FindSubmatch(listing)
	Expect(m).NotTo(BeNil(), "the cache bucket holds the archive %s:\n%s", digest, listing)
	req, err = http.NewRequestWithContext(ctx, http.MethodDelete, bucket+"/"+string(m[1]), nil)
	Expect(err).NotTo(HaveOccurred())
	req.Header.Set("Authorization", motoAuth)
	resp, err = http.DefaultClient.Do(req)
	Expect(err).NotTo(HaveOccurred())
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	Expect(resp.StatusCode).To(Equal(http.StatusNoContent), "%s", body)
}

var _ = Describe("The cache", Label(testsupport.E2E, testsupport.Req(7), testsupport.Req(28)), func() {
	It("saves, restores by exact key and by fallback, and replaces an entry whose archive is gone, with the real agent",
		Label(
			testsupport.Op("cache.registry.get"), testsupport.Op("cache.entry.peek"), testsupport.Op("cache.entry.create"),
			testsupport.Op("cache.entry.commit"), testsupport.Op("cache.entry.retrieve"), testsupport.Op("cache.entry.expire"),
			testsupport.Op("cache.entry.confirm"),
		),
		func(ctx SpecContext) {
			mustPass(ctx, "cache-save.yml")
			creates := cacheCalls(ctx, "store", "e2e_stale")
			Expect(creates).To(HaveLen(1))
			Expect(creates[0].Status).To(Equal(http.StatusOK))
			deleteCacheBlob(ctx, creates[0].Request.Blobs[0].Digest.Value)

			log := mustPass(ctx, "cache-restore.yml")
			Expect(log).To(ContainSubstring("restore-checked"))

			By("an exact hit, which the agent confirms")
			hits := cacheCalls(ctx, "retrieve", "e2e_roundtrip")
			Expect(hits).To(HaveLen(1))
			Expect(hits[0].Status).To(Equal(http.StatusOK))
			Expect(hits[0].Response.Fallback).To(BeFalse())
			Expect(cacheCalls(ctx, "confirm", "e2e_roundtrip")).To(ContainElement(HaveField("Status", http.StatusOK)))

			By("a fallback hit on the mandatory part, answering the stored key, which the agent doesn't confirm")
			hits = cacheCalls(ctx, "retrieve", "e2e_fallback")
			Expect(hits).To(HaveLen(1))
			Expect(hits[0].Status).To(Equal(http.StatusOK))
			Expect(hits[0].Response.Fallback).To(BeTrue())
			Expect(hits[0].Request.CacheKey[1].Value).To(Equal("new"))
			Expect(hits[0].Response.CacheKey[1].Value).To(Equal("old"))
			Expect(cacheCalls(ctx, "confirm", "e2e_fallback")).To(BeEmpty())

			By("a hit whose archive is gone fails the digest check, and the agent expires it")
			expires := cacheCalls(ctx, "expire", "e2e_stale")
			Expect(expires).To(HaveLen(1))
			Expect(expires[0].Status).To(Equal(http.StatusOK))
			Expect(expires[0].Response.Existed).To(BeTrue())
			Expect(expires[0].Request.UploadID).To(Equal(creates[0].Response.UploadID))

			mustPass(ctx, "cache-resave.yml")
			peeks := cacheCalls(ctx, "peek", "e2e_stale")
			Expect(peeks).To(HaveLen(2))
			Expect(peeks[1].Status).To(Equal(http.StatusNotFound), "the expired entry is gone")
			creates = cacheCalls(ctx, "store", "e2e_stale")
			Expect(creates).To(HaveLen(2), "a later save creates the entry again")
			commits := 0
			for _, c := range recorded[cacheCall](ctx, cacheFile) {
				if c.Op == "commit" && c.Request.UploadID == creates[1].Response.UploadID && c.Status == http.StatusOK {
					commits++
				}
			}
			Expect(commits).To(BeNumerically(">=", 1))
			for _, c := range recorded[cacheCall](ctx, cacheFile) {
				Expect(c.Status).To(BeNumerically("<", 500), "%+v", c)
			}
		}, SpecTimeout(15*time.Minute))
})
