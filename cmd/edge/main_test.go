package main

import (
	"bytes"
	"compress/gzip"
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/spf13/pflag"
	wsconfig "github.com/steading-ai/workshop/config"

	"github.com/steading-ai/thresh/internal/domain/job"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/infra/defs/routes"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("The edge's configuration", Label(testsupport.Unit, testsupport.Req(34), testsupport.Op("logs.chunk.upload")), func() {
	It("loads from its defaults alone, as the function starts with no settings", func() {
		testsupport.ForbidNetwork()
		flags := pflag.NewFlagSet("edge", pflag.ContinueOnError)
		Expect(wsconfig.Bind(table, flags)).To(Succeed())
		s, _, err := wsconfig.Load[settings](table, flags, func(string) string { return "" })
		Expect(err).NotTo(HaveOccurred())
		Expect(s.LogMaxSize).To(Equal(int64(1 << 30)))
		Expect(s.ChunksMaxSize).To(Equal(int64(job.ChunksMaxSizeBytes)))
		Expect(s.Bucket).To(Equal(defs.Store.Name))
		Expect(check(s)).To(Succeed())
	})

	load := func(vars map[string]string) settings {
		GinkgoHelper()
		flags := pflag.NewFlagSet("edge", pflag.ContinueOnError)
		Expect(wsconfig.Bind(table, flags)).To(Succeed())
		s, _, err := wsconfig.Load[settings](table, flags, func(k string) string { return vars[k] })
		Expect(err).NotTo(HaveOccurred())
		return s
	}

	It("refuses to start when the agent's chunk size is over what fits through API Gateway and Lambda", func() {
		testsupport.ForbidNetwork()
		over := load(map[string]string{"THRESH_CHUNKS_MAX_SIZE_BYTES": fmt.Sprint(4<<20 + 1)})
		Expect(check(over)).To(MatchError(ContainSubstring("chunks_max_size_bytes 4194305 is over the largest chunk the edge takes through API Gateway, 4194304")))
		at := load(map[string]string{"THRESH_CHUNKS_MAX_SIZE_BYTES": fmt.Sprint(4 << 20)})
		Expect(check(at)).To(Succeed())
	})

	It("keeps a chunk of incompressible output, gzipped and base64-encoded, under Lambda's invocation payload", func() {
		raw := make([]byte, maxChunk)
		_, _ = rand.Read(raw)
		var gz bytes.Buffer
		w := gzip.NewWriter(&gz)
		_, err := w.Write(raw)
		Expect(err).NotTo(HaveOccurred())
		Expect(w.Close()).To(Succeed())
		// 64 KiB for the event's other fields: headers, path and context.
		Expect(base64.StdEncoding.EncodedLen(gz.Len()) + 64<<10).To(BeNumerically("<", routes.MaxInvokePayload))
	})

	It("refuses a heartbeat interval over half the heartbeat-loss deadline, which would lose healthy environments' jobs", Label(testsupport.Req(21)), func() {
		testsupport.ForbidNetwork()
		after := map[state.TimerKind]time.Duration{state.HeartbeatLossTimer: 3 * time.Minute}
		Expect(checkHeartbeat(load(nil), after)).To(Succeed(), "the defaults fit")
		Expect(checkHeartbeat(load(map[string]string{"THRESH_HEARTBEAT_INTERVAL": "90"}), after)).To(Succeed())
		Expect(checkHeartbeat(load(map[string]string{"THRESH_HEARTBEAT_INTERVAL": "91"}), after)).To(MatchError(ContainSubstring("THRESH_DEADLINE_HEARTBEAT_LOSS_SECONDS")))
		Expect(checkHeartbeat(load(map[string]string{"THRESH_HEARTBEAT_INTERVAL": "600"}), nil)).To(Succeed(), "no deadline, nothing to fit")
	})

	DescribeTable("refuses a workload-identity setting jobs' AWS SDKs can't use", Label(testsupport.Req(28)),
		func(role, u, message string) {
			testsupport.ForbidNetwork()
			Expect(check(load(map[string]string{"THRESH_WORKLOAD_ROLE_ARN": role, "THRESH_WORKLOAD_CREDENTIALS_URL": u, "THRESH_CACHE_REGION": "eu-west-1"}))).To(MatchError(ContainSubstring(message)))
		},
		Entry("a role without a URL", "arn:aws:iam::123456789012:role/r", "", "go together"),
		Entry("a URL without a role", "", "https://ci.example.com/env/credentials", "go together"),
		Entry("a role that isn't one", "arn:aws:iam::123456789012:user/u", "https://ci.example.com/env/credentials", "not an IAM role ARN"),
		Entry("an http URL", "arn:aws:iam::123456789012:role/r", "http://ci.example.com/env/credentials", "https URL"),
		Entry("another path", "arn:aws:iam::123456789012:role/r", "https://ci.example.com/creds", "https URL"),
		Entry("a query", "arn:aws:iam::123456789012:role/r", "https://ci.example.com/env/credentials?x=1", "no user, query or fragment"),
		Entry("a user", "arn:aws:iam::123456789012:role/r", "https://u:p@ci.example.com/env/credentials", "no user, query or fragment"),
	)

	It("takes a role and an https credential URL together, with the cache bucket's region", Label(testsupport.Req(28)), func() {
		testsupport.ForbidNetwork()
		env := map[string]string{
			"THRESH_WORKLOAD_ROLE_ARN": "arn:aws:iam::123456789012:role/thresh-job-runner", "THRESH_WORKLOAD_CREDENTIALS_URL": "https://ci.example.com/env/credentials",
		}
		Expect(check(load(env))).To(MatchError(ContainSubstring("needs cache_region")))
		env["THRESH_CACHE_REGION"] = "eu-west-1"
		Expect(check(load(env))).To(Succeed())
	})

	DescribeTable("refuses to start with a setting that isn't positive",
		func(key, message string) {
			testsupport.ForbidNetwork()
			Expect(check(load(map[string]string{key: "0"}))).To(MatchError(ContainSubstring(message)))
		},
		Entry("chunk size", "THRESH_CHUNKS_MAX_SIZE_BYTES", "chunks_max_size_bytes must be positive"),
		Entry("chunk interval", "THRESH_CHUNKS_INTERVAL_SECONDS", "chunks_interval_seconds must be positive"),
		Entry("log size", "THRESH_LOG_MAX_SIZE_BYTES", "log_max_size_bytes must be positive"),
	)

	It("sets no job timeout by default, as Buildkite doesn't, and refuses a maximum an environment's lifetime leaves no room for (R1, R13)", Label(testsupport.Req(1), testsupport.Req(13)), func() {
		testsupport.ForbidNetwork()
		s := load(nil)
		Expect(s.TimeoutMaximum).To(BeZero())
		Expect(s.TimeoutDefault).To(BeZero())
		Expect(check(load(map[string]string{"THRESH_JOB_TIMEOUT_MAXIMUM_MINUTES": "225"}))).To(Succeed())
		Expect(check(load(map[string]string{"THRESH_JOB_TIMEOUT_MAXIMUM_MINUTES": "226"}))).To(MatchError(ContainSubstring("from 0 to 225, got 226")))
		Expect(check(load(map[string]string{"THRESH_JOB_TIMEOUT_DEFAULT_MINUTES": "-1"}))).To(MatchError(ContainSubstring("job_timeout_default_minutes")))
	})

	It("counts a minute of a job's timeout as 60 seconds unless a development stack shortens it, and refuses one of no seconds (R23)", Label(testsupport.Req(23)), func() {
		testsupport.ForbidNetwork()
		Expect(load(nil).TimeoutMinute).To(Equal(60))
		Expect(check(load(map[string]string{"THRESH_JOB_TIMEOUT_MINUTE_SECONDS": "20"}))).To(Succeed())
		Expect(check(load(map[string]string{"THRESH_JOB_TIMEOUT_MINUTE_SECONDS": "0"}))).To(MatchError(ContainSubstring("job_timeout_minute_seconds must be positive")))
	})

	It("presigns artifact URLs for an hour at most, and refuses a multipart threshold or part size S3 can't honour", Label(testsupport.Req(7)), func() {
		testsupport.ForbidNetwork()
		s := load(nil)
		Expect(s.ArtifactExpiry).To(Equal(3600))
		Expect(s.ArtifactThreshold).To(Equal(int64(5 << 30)))
		Expect(check(load(map[string]string{"THRESH_ARTIFACT_URL_EXPIRY_SECONDS": "3601"}))).To(MatchError(ContainSubstring("artifact_url_expiry_seconds must be from 1 to 3600")))
		Expect(check(load(map[string]string{"THRESH_ARTIFACT_URL_EXPIRY_SECONDS": "0"}))).To(MatchError(ContainSubstring("artifact_url_expiry_seconds")))
		Expect(check(load(map[string]string{"THRESH_ARTIFACT_MULTIPART_THRESHOLD_BYTES": "16777216", "THRESH_ARTIFACT_PART_SIZE_BYTES": "8388608"}))).To(Succeed())
		Expect(check(load(map[string]string{"THRESH_ARTIFACT_MULTIPART_THRESHOLD_BYTES": "1024"}))).To(MatchError(ContainSubstring("multipart threshold")))
		Expect(check(load(map[string]string{"THRESH_ARTIFACT_PART_SIZE_BYTES": "1024"}))).To(MatchError(ContainSubstring("part size")))
	})
})
