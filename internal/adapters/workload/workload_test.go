package workload_test

import (
	"bytes"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/sts"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	adapter "github.com/steading-ai/thresh/internal/adapters/workload"
	"github.com/steading-ai/thresh/internal/creds/workload"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

// recorder keeps the body of every request the client sends.
type recorder struct {
	mu     sync.Mutex
	bodies []url.Values
}

func (r *recorder) RoundTrip(req *http.Request) (*http.Response, error) {
	b, err := io.ReadAll(req.Body)
	if err != nil {
		return nil, err
	}
	v, err := url.ParseQuery(string(b))
	if err != nil {
		return nil, err
	}
	r.mu.Lock()
	r.bodies = append(r.bodies, v)
	r.mu.Unlock()
	req.Body = io.NopCloser(bytes.NewReader(b))
	return http.DefaultTransport.RoundTrip(req)
}

var _ = Describe("Assuming the job-runner role through Moto's STS", Label(testsupport.Integration, "workload", testsupport.Req(28)), func() {
	It("sends the job's session policy, tags and duration, and returns the session", func(ctx SpecContext) {
		e := stack.Use(ctx)
		rec := &recorder{}
		client := sts.NewFromConfig(aws.Config{
			Region:      devstack.Region,
			Credentials: credentials.NewStaticCredentialsProvider(devstack.AccessKeyID, devstack.SecretAccessKey, ""),
			HTTPClient:  &http.Client{Transport: rec},
		}, func(o *sts.Options) { o.BaseEndpoint = aws.String(e.STS) })
		cfg := workload.Config{RoleARN: "arn:aws:iam::123456789012:role/thresh-job-runner", Bucket: "thresh-local", CacheBucket: "thresh-cache"}
		now := time.Now()
		job := workload.Job{ID: "01WORKLOADSPEC", PipelineID: "01PIPE", PipelineSlug: "hello", QueueKey: "deploy", TimeoutDue: now.Add(40 * time.Minute)}
		iss := &workload.Issuer{STS: adapter.STS{API: client}, Config: cfg, Now: func() time.Time { return now }}

		s, err := iss.IssueFor(ctx, job)
		Expect(err).NotTo(HaveOccurred())
		Expect(s.AccessKeyID).NotTo(BeEmpty())
		Expect(s.SecretAccessKey).NotTo(BeEmpty())
		Expect(s.SessionToken).NotTo(BeEmpty())
		Expect(s.Expiration).To(BeTemporally("~", now.Add(40*time.Minute), time.Minute))

		Expect(rec.bodies).To(HaveLen(1))
		sent := rec.bodies[0]
		Expect(sent.Get("Action")).To(Equal("AssumeRole"))
		Expect(sent.Get("RoleArn")).To(Equal(cfg.RoleARN))
		Expect(sent.Get("RoleSessionName")).To(Equal("thresh-job-01WORKLOADSPEC"))
		policy, err := workload.Policy(cfg, job)
		Expect(err).NotTo(HaveOccurred())
		Expect(sent.Get("Policy")).To(Equal(policy))
		Expect(sent.Get("DurationSeconds")).To(Equal("2400"), "the job's 40 minutes left, under the hour docs/security.md allows")
		tags := map[string]string{}
		for i := 1; sent.Has("Tags.member." + strconv.Itoa(i) + ".Key"); i++ {
			tags[sent.Get("Tags.member."+strconv.Itoa(i)+".Key")] = sent.Get("Tags.member." + strconv.Itoa(i) + ".Value")
		}
		// No branch: the job names none, so it carries no thresh:branch.
		Expect(tags).To(Equal(map[string]string{"thresh:job": job.ID, "thresh:pipeline": "hello", "thresh:queue": "deploy", "thresh:pull_request": "false"}))
	})
})
