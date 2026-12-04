package artifacts_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"io"
	"maps"
	"mime/multipart"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/adapters/artifacts"
	"github.com/steading-ai/thresh/internal/adapters/provision"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/artifact"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

func TestArtifacts(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Artifacts Suite")
}

// key returns a key no other spec uses.
func key() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return artifact.Key("b", "j", hex.EncodeToString(b))
}

// post sends the form as the agent does: its fields, then the file last
// (docs/specs/009-artifacts.md "Single form upload").
func post(ctx context.Context, f artifact.Form, body []byte) *http.Response {
	GinkgoHelper()
	var buf bytes.Buffer
	w := multipart.NewWriter(&buf)
	for k, v := range f.Fields {
		Expect(w.WriteField(k, v)).To(Succeed())
	}
	part, err := w.CreateFormFile("file", "out.bin")
	Expect(err).NotTo(HaveOccurred())
	_, _ = part.Write(body)
	Expect(w.Close()).To(Succeed())
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, f.URL, &buf)
	Expect(err).NotTo(HaveOccurred())
	req.Header.Set("Content-Type", w.FormDataContentType())
	resp, err := http.DefaultClient.Do(req)
	Expect(err).NotTo(HaveOccurred())
	_ = resp.Body.Close()
	return resp
}

// with returns f with field k set to v.
func with(f artifact.Form, k, v string) artifact.Form {
	fields := maps.Clone(f.Fields)
	fields[k] = v
	return artifact.Form{URL: f.URL, Fields: fields}
}

// fetch GETs u with no credentials and returns its status and body.
func fetch(ctx context.Context, method, u string, body []byte) (*http.Response, []byte) {
	GinkgoHelper()
	req, err := http.NewRequestWithContext(ctx, method, u, bytes.NewReader(body))
	Expect(err).NotTo(HaveOccurred())
	if body != nil {
		req.ContentLength = int64(len(body))
	}
	resp, err := http.DefaultClient.Do(req)
	Expect(err).NotTo(HaveOccurred())
	defer func() { _ = resp.Body.Close() }()
	b, err := io.ReadAll(resp.Body)
	Expect(err).NotTo(HaveOccurred())
	return resp, b
}

// expiresWithin asserts that the presigned URL u lasts at most d.
func expiresWithin(u string, d time.Duration) {
	GinkgoHelper()
	parsed, err := url.Parse(u)
	Expect(err).NotTo(HaveOccurred())
	secs, err := strconv.Atoi(parsed.Query().Get("X-Amz-Expires"))
	Expect(err).NotTo(HaveOccurred(), u)
	Expect(time.Duration(secs) * time.Second).To(And(BeNumerically(">", 0), BeNumerically("<=", d)))
}

var _ = Describe("Artifact storage against the stack", Ordered, Label(testsupport.Integration, testsupport.Req(7)), func() {
	var store artifacts.Storage

	BeforeAll(func(ctx SpecContext) {
		e := stack.Use(ctx)
		client := provision.NewClients(provision.Endpoints{DynamoDB: e.DynamoDB, SQS: e.SQS, S3: e.S3},
			provision.Credentials{AccessKeyID: devstack.AccessKeyID, SecretAccessKey: devstack.SecretAccessKey, Region: devstack.Region}).S3
		store = artifacts.Storage{API: client, Presign: s3.NewPresignClient(client), Bucket: defs.Store.Name, Expiry: artifacts.MaxExpiry}
	})

	It("takes a form upload of exactly the stated size and type, and serves it to an unauthenticated GET", Label(testsupport.Op("artifacts.storage.upload"), testsupport.Op("artifacts.storage.download")), func(ctx SpecContext) {
		k := key()
		body := []byte("hello, artifact")
		f, err := store.PostForm(ctx, k, "text/plain", int64(len(body)))
		Expect(err).NotTo(HaveOccurred())

		var policy struct{ Expiration time.Time }
		raw, err := base64.StdEncoding.DecodeString(f.Fields["policy"])
		Expect(err).NotTo(HaveOccurred())
		Expect(json.Unmarshal(raw, &policy)).To(Succeed())
		Expect(policy.Expiration).To(BeTemporally("<=", time.Now().Add(artifacts.MaxExpiry)))

		Expect(post(ctx, f, append(body, '!')).StatusCode).To(BeNumerically(">=", 400), "a body over the stated size is refused")
		Expect(post(ctx, with(f, "key", key()), body).StatusCode).To(BeNumerically(">=", 400), "another key is refused")
		Expect(post(ctx, with(f, "Content-Type", "text/html"), body).StatusCode).To(BeNumerically(">=", 400), "another content type is refused")
		Expect(post(ctx, f, body).StatusCode).To(BeNumerically("<", 300))
		Expect(store.Size(ctx, k)).To(Equal(int64(len(body))))

		u, err := store.GetURL(ctx, k)
		Expect(err).NotTo(HaveOccurred())
		expiresWithin(u, artifacts.MaxExpiry)
		resp, got := fetch(ctx, http.MethodGet, u, nil)
		Expect(resp.StatusCode).To(Equal(http.StatusOK))
		Expect(got).To(Equal(body))
		Expect(resp.Header.Get("Content-Type")).To(Equal("text/plain"))
	})

	It("takes a multipart upload through part URLs of exactly the parts' lengths, completes it from their ETags, and aborts once and again", Label(testsupport.Op("artifacts.storage.upload")), func(ctx SpecContext) {
		k := key()
		id, err := store.CreateMultipart(ctx, k, "application/octet-stream")
		Expect(err).NotTo(HaveOccurred())
		first := bytes.Repeat([]byte("a"), artifact.MinPartSize)
		second := []byte("tail")
		var parts []artifact.Part
		for n, body := range [][]byte{first, second} {
			u, err := store.PartURL(ctx, k, id, n+1, int64(len(body)))
			Expect(err).NotTo(HaveOccurred())
			expiresWithin(u, artifacts.MaxExpiry)
			parsed, err := url.Parse(u)
			Expect(err).NotTo(HaveOccurred())
			Expect(strings.Split(parsed.Query().Get("X-Amz-SignedHeaders"), ";")).To(ContainElement("content-length"))
			resp, _ := fetch(ctx, http.MethodPut, u, append(slices.Clone(body), '!'))
			Expect(resp.StatusCode).To(BeNumerically(">=", 400), "a part over its length is refused")
			resp, _ = fetch(ctx, http.MethodPut, u, body)
			Expect(resp.StatusCode).To(Equal(http.StatusOK))
			Expect(resp.Header.Get("ETag")).NotTo(BeEmpty())
			parts = append(parts, artifact.Part{Number: n + 1, ETag: resp.Header.Get("ETag")})
		}
		Expect(store.Complete(ctx, k, id, parts)).To(Succeed())
		u, err := store.GetURL(ctx, k)
		Expect(err).NotTo(HaveOccurred())
		_, got := fetch(ctx, http.MethodGet, u, nil)
		Expect(got).To(Equal(append(first, second...)))
		Expect(store.Size(ctx, k)).To(Equal(int64(len(first) + len(second))))
		_, err = store.Size(ctx, key())
		Expect(err).To(MatchError(artifact.ErrNotFound))

		k = key()
		other, err := store.CreateMultipart(ctx, k, "")
		Expect(err).NotTo(HaveOccurred())
		Expect(store.Abort(ctx, k, other)).To(Succeed())
		Expect(store.Abort(ctx, k, other)).To(Succeed(), "an upload already gone")
		Expect(store.Complete(ctx, k, other, parts)).To(MatchError(artifact.ErrNoUpload))
	})

	It("presigns for the endpoint it is opened with, and refuses an expiry over the most", func(ctx SpecContext) {
		GinkgoT().Setenv("AWS_ACCESS_KEY_ID", devstack.AccessKeyID)
		GinkgoT().Setenv("AWS_SECRET_ACCESS_KEY", devstack.SecretAccessKey)
		GinkgoT().Setenv("AWS_REGION", devstack.Region)
		s, err := artifacts.Open(ctx, defs.Store.Name, true, "http://s3:7070", time.Minute)
		Expect(err).NotTo(HaveOccurred())
		u, err := s.GetURL(ctx, "artifacts/x")
		Expect(err).NotTo(HaveOccurred())
		Expect(u).To(HavePrefix("http://s3:7070/" + defs.Store.Name + "/artifacts/x?"))
		f, err := s.PostForm(ctx, "artifacts/x", "", 1)
		Expect(err).NotTo(HaveOccurred())
		Expect(f.URL).To(Equal("http://s3:7070/" + defs.Store.Name))
		Expect(u).To(ContainSubstring("X-Amz-Expires=60"))
		_, err = artifacts.Open(ctx, defs.Store.Name, true, "", artifacts.MaxExpiry+time.Second)
		Expect(err).To(HaveOccurred())
	})
})
