package e2e_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	threshv1 "github.com/steading-ai/thresh/gen/thresh/v1"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// m4Secret is the value of DEPLOY_KEY the protocol build reads, distinctive
// enough that finding it in a log can only mean it leaked.
const m4Secret = "MILESTONE-FOUR-DEPLOY-KEY"

// edgeRequest is one request the edge logged (edge.Router's access log).
type edgeRequest struct {
	Op     string `json:"op"`
	Status int    `json:"status"`
	EnvID  string `json:"env_id"`
	JobID  string `json:"job_id"`
}

// edgeRequests returns every request the stack's edge replicas logged.
func edgeRequests(ctx context.Context) []edgeRequest {
	GinkgoHelper()
	var out []edgeRequest
	for _, c := range strings.Fields(docker(ctx, "ps", "--all", "--quiet",
		"--filter", "label=com.docker.compose.project="+s.Endpoints.Project, "--filter", "label=com.docker.compose.service=edge")) {
		for line := range strings.Lines(docker(ctx, "logs", c)) {
			i := strings.IndexByte(line, '{')
			if i < 0 || !strings.Contains(line, `"msg":"edge request"`) {
				continue
			}
			var r edgeRequest
			Expect(json.Unmarshal([]byte(line[i:]), &r)).To(Succeed(), line)
			out = append(out, r)
		}
	}
	return out
}

// dumped is an item as threshctl dump prints it: its sort key, ID and state.
type dumped struct {
	SK    string `json:"sk"`
	ID    string `json:"id"`
	State string `json:"state"`
}

// dumpItems reads every item of the stack's table whose sort key is sk.
func dumpItems(ctx context.Context, g Gomega, sk string) []dumped {
	cmd := exec.CommandContext(ctx, filepath.Join(s.Bin, "threshctl"), "dump")
	var stdout, stderr bytes.Buffer
	cmd.Dir, cmd.Env, cmd.Stdout, cmd.Stderr = s.Root, append(os.Environ(), s.Endpoints.Env()...), &stdout, &stderr
	g.Expect(cmd.Run()).To(Succeed(), stderr.String())
	var out []dumped
	for line := range strings.Lines(stdout.String()) {
		var it dumped
		g.Expect(json.Unmarshal([]byte(line), &it)).To(Succeed(), line)
		if it.SK == sk {
			out = append(out, it)
		}
	}
	return out
}

// probe is a request the recorder sent itself, with the pinned agent's
// API client, and the part of its answer a spec checks.
type probe struct {
	Op               string `json:"op"`
	OrganizationSlug string `json:"organization_slug"`
	Action           string `json:"action"`
	Error            string `json:"error"`
}

// probes returns the recorder's own requests of op.
func probes(ctx SpecContext, op string) []probe {
	GinkgoHelper()
	return slices.DeleteFunc(recorded[probe](ctx, probesFile), func(p probe) bool { return p.Op != op })
}

// answered reports whether r got an answer the protocol specifies for a
// request that is in order: a 2xx, or the 404 of a cache miss
// (docs/specs/013-cache.md), which a save's peek gets for a new entry.
func answered(r edgeRequest) bool {
	return r.Status < 400 || (r.Status == http.StatusNotFound && (r.Op == "cache.entry.peek" || r.Op == "cache.entry.retrieve"))
}

// Credentials a stored log must never hold: a job token, and a JWT such as
// an OIDC token.
var (
	jobTokenText = regexp.MustCompile(`bkaj_[A-Za-z0-9_-]{8,}`)
	jwtText      = regexp.MustCompile(`eyJ[A-Za-z0-9_-]+\.eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+`)
)

var _ = Describe("Milestone 4: every supported job-side command with the real agent", Ordered, Serial, ContinueOnFailure, Label(testsupport.Acceptance, testsupport.E2E, "milestone:m4", testsupport.Req(6), testsupport.Req(7)), func() {
	var (
		u                 *submitter
		protocol, sibling string
		// envs are the environments the milestone's builds ran in.
		envs []string
		// logs are the stored logs of every job of the milestone's builds.
		logs = map[string]string{}
		// requests are the edge's request log once the builds have ended.
		requests []edgeRequest
	)

	BeforeAll(func(ctx SpecContext) {
		threshctl(ctx, m4Secret+"\n", "secret", "put", "-cluster", "default", "DEPLOY_KEY")
		u = newSubmitter(ctx)
		// The native API takes dependent steps, which the development
		// route doesn't.
		submitFile := func(file string) string {
			yaml, err := os.ReadFile(filepath.Join(s.Root, "test", "e2e", "testdata", file))
			Expect(err).NotTo(HaveOccurred())
			got, err := u.builds.SubmitBuild(u.as(ctx), &threshv1.SubmitBuildRequest{PipelineSlug: "hello", Message: "m4_test.go", PipelineYaml: string(yaml)})
			Expect(err).NotTo(HaveOccurred())
			id := got.GetBuild().GetBuildId()
			track(id)
			return id
		}
		protocol = submitFile("m4-protocol.yml")
		// While the block step holds the build, the gone cache's archive
		// is deleted, so the restore after it expires the entry.
		gate, _ := u.graphJob(ctx, protocol, "archive deleted", threshv1.JobState_JOB_STATE_BLOCKED)
		stores := cacheCalls(ctx, "store", "m4_gone")
		Expect(stores).NotTo(BeEmpty())
		deleteCacheBlob(ctx, stores[len(stores)-1].Request.Blobs[0].Digest.Value)
		_, err := u.builds.UnblockJob(u.as(ctx), &threshv1.UnblockJobRequest{JobId: gate.GetJobId(), Fields: map[string]string{}})
		Expect(err).NotTo(HaveOccurred())
		await(ctx, protocol, 15*time.Minute)
		sibling = submitFile("m4-cancel.yml")
		await(ctx, sibling, 10*time.Minute)
		expectInvariants(ctx)
		Eventually(ctx, func(g Gomega) {
			envs = nil
			for _, j := range dumpJobs(ctx, g) {
				if (j.BuildID == protocol || j.BuildID == sibling) && j.EnvID != "" && !slices.Contains(envs, j.EnvID) {
					envs = append(envs, j.EnvID)
				}
			}
			g.Expect(envs).NotTo(BeEmpty())
		}).WithTimeout(time.Minute).WithPolling(2 * time.Second).Should(Succeed())
		for _, b := range []string{protocol, sibling} {
			got, err := u.builds.GetBuildGraph(u.as(ctx), &threshv1.GetBuildGraphRequest{BuildId: b})
			Expect(err).NotTo(HaveOccurred())
			for _, j := range got.GetJobs() {
				if j.GetType() == threshv1.JobType_JOB_TYPE_COMMAND {
					logs[j.GetLabel()] = string(output(ctx, j.GetJobId()))
				}
			}
		}
		requests = edgeRequests(ctx)
	})

	// step returns the protocol build's job of the step labelled label,
	// finished, and its stored log.
	step := func(ctx SpecContext, label string) (*threshv1.Job, string) {
		GinkgoHelper()
		j, _ := u.graphJob(ctx, protocol, label, threshv1.JobState_JOB_STATE_FINISHED)
		return j, logs[label]
	}

	It("passes the protocol build, each step doing what its commands say", func(ctx SpecContext) {
		u.buildState(ctx, protocol, threshv1.BuildState_BUILD_STATE_PASSED)

		produce, log := step(ctx, "produced")
		Expect(produce.GetExitStatus()).To(BeZero(), log)
		Expect(log).To(ContainSubstring("label=produced\n"), "step update, then step get")
		sum := regexp.MustCompile(`report-sha256=([0-9a-f]{64})`).FindStringSubmatch(log)
		Expect(sum).To(HaveLen(2), log)

		consume, log := step(ctx, "consume")
		Expect(consume.GetExitStatus()).To(BeZero(), log)
		Expect(log).To(ContainSubstring("downloaded-sha256="+sum[1]+"\n"), "artifact download")
		Expect(log).To(ContainSubstring("searched-sha256="+sum[1]+"\n"), "artifact shasum")
		Expect(log).To(ContainSubstring("release=1.2.3\n"), "meta-data set, then get")
		Expect(log).To(ContainSubstring("channel=stable\n"), "meta-data set-batch, then get")
		keys := regexp.MustCompile(`(?s)keys-begin\n(.*)keys-end`).FindStringSubmatch(log)
		Expect(keys).To(HaveLen(2), log)
		Expect(strings.Fields(keys[1])).To(ContainElements("release", "channel", "flavour"), "meta-data keys")

		promise, log := step(ctx, "promise")
		Expect(promise.GetExitStatus()).To(BeEquivalentTo(42), "the promised failure stands over exit 0: %s", log)

		dynamic, log := step(ctx, "dynamic")
		Expect(dynamic.GetExitStatus()).To(BeZero(), log)
		Expect(log).To(ContainSubstring("dynamic step ran"), "pipeline upload added the step")

		_, log = step(ctx, "cache-restore")
		Expect(log).To(ContainSubstring("restored=cached by the milestone\n"), "cache save, then restore")
		Expect(log).To(ContainSubstring("gone-not-restored"), "the entry whose archive is gone isn't restored")
		Expect(cacheCalls(ctx, "expire", "m4_gone")).To(ContainElement(HaveField("Status", http.StatusOK)), "the agent expires it")

		stop, log := step(ctx, "stop")
		Expect(stop.GetExitStatus()).To(BeZero(), log)
	})

	It("reads the identity of each registering agent's token with the pinned agent's API client", Label(testsupport.Op("token.identity")), func(ctx SpecContext) {
		ids := probes(ctx, "token.identity")
		registrations := slices.DeleteFunc(slices.Clone(requests), func(r edgeRequest) bool { return r.Op != "agent.register" })
		Expect(ids).To(HaveLen(len(registrations)), "one identity read for each registration the edge logged")
		Expect(ids).To(HaveEach(HaveField("Error", BeEmpty())))
		Expect(ids).To(HaveEach(HaveField("OrganizationSlug", Not(BeEmpty()))))
		Expect(slices.ContainsFunc(requests, func(r edgeRequest) bool { return r.Op == "token.identity" && r.Status == http.StatusOK })).To(BeTrue())
	})

	It("tells the consume job's agent to disconnect when it pings after its finish, with the pinned agent's API client", Label(testsupport.Op("dispatch.ping")), func(ctx SpecContext) {
		Expect(probes(ctx, "dispatch.ping")).To(ConsistOf(HaveField("Action", "disconnect")), "one ping, for the one job marked for it")
		consume, _ := u.graphJob(ctx, protocol, "consume", threshv1.JobState_JOB_STATE_FINISHED)
		var env string
		for _, j := range dumpJobs(ctx, Default) {
			if j.ID == consume.GetJobId() {
				env = j.EnvID
			}
		}
		Expect(env).NotTo(BeEmpty())
		Expect(slices.ContainsFunc(requests, func(r edgeRequest) bool {
			return r.Op == "dispatch.ping" && r.Status == http.StatusOK && r.EnvID == env
		})).To(BeTrue(), "the edge answered the ping from the consume job's environment")
	})

	It("cancels the sibling build's running step with step cancel, then the build with build cancel", func(ctx SpecContext) {
		u.buildState(ctx, sibling, threshv1.BuildState_BUILD_STATE_CANCELED)
		_, _ = u.graphJob(ctx, sibling, "victim", threshv1.JobState_JOB_STATE_CANCELED)
		Expect(logs["victim"]).To(ContainSubstring("saw-cancel"))
		Expect(logs["canceler"]).To(ContainSubstring("victim=finished\n"), "step get state reports the canceled step finished")
	})

	It("ends every environment the builds used, and leaves no container", func(ctx SpecContext) {
		Eventually(ctx, func(g Gomega) {
			states := map[string]string{}
			for _, it := range dumpItems(ctx, g, "ENV") {
				if slices.Contains(envs, it.ID) {
					states[it.ID] = it.State
				}
			}
			g.Expect(states).To(HaveLen(len(envs)))
			g.Expect(states).To(HaveEach(Equal("terminated")))
		}).WithTimeout(3 * time.Minute).WithPolling(2 * time.Second).Should(Succeed())
		Expect(environments(ctx, devstack.RunLabel, s.Endpoints.Project)).To(BeEmpty(), "environment containers left")
	})

	It("keeps the secret, the OIDC token and the job token out of every stored log", Label(testsupport.Req(27)), func() {
		Expect(logs).NotTo(BeEmpty())
		for label, log := range logs {
			Expect(log).NotTo(ContainSubstring(m4Secret), label)
			Expect(jobTokenText.FindString(log)).To(BeEmpty(), label)
			Expect(jwtText.FindString(log)).To(BeEmpty(), label)
		}
		Expect(logs["produced"]).To(ContainSubstring("step-secret=[REDACTED]"))
		Expect(logs["produced"]).To(ContainSubstring("secret-get=[REDACTED]"))
		Expect(logs["produced"]).To(ContainSubstring("job-token=[REDACTED]"))
		Expect(logs["produced"]).To(ContainSubstring("oidc=[REDACTED]"))
	})

	DescribeTable("calls every supported operation at least once",
		func(op string) {
			Expect(slices.ContainsFunc(requests, func(r edgeRequest) bool {
				return r.Op == op && slices.Contains(envs, r.EnvID) && answered(r)
			})).To(BeTrue(), "no %s from the milestone's environments answered as the protocol specifies; the edge logged %+v",
				op, slices.DeleteFunc(slices.Clone(requests), func(r edgeRequest) bool { return r.Op != op }))
		},
		Entry("the milestone run called agent.register", Label(testsupport.Op("agent.register")), "agent.register"),
		Entry("the milestone run called agent.connect", Label(testsupport.Op("agent.connect")), "agent.connect"),
		Entry("the milestone run called agent.heartbeat", Label(testsupport.Op("agent.heartbeat")), "agent.heartbeat"),
		Entry("the milestone run called agent.disconnect", Label(testsupport.Op("agent.disconnect")), "agent.disconnect"),
		Entry("the milestone run called agent.stop", Label(testsupport.Op("agent.stop")), "agent.stop"),
		Entry("the milestone run called job.acquire", Label(testsupport.Op("job.acquire")), "job.acquire"),
		Entry("the milestone run called job.start", Label(testsupport.Op("job.start")), "job.start"),
		Entry("the milestone run called job.state", Label(testsupport.Op("job.state")), "job.state"),
		Entry("the milestone run called job.finish", Label(testsupport.Op("job.finish")), "job.finish"),
		Entry("the milestone run called job.promise_failure", Label(testsupport.Op("job.promise_failure")), "job.promise_failure"),
		Entry("the milestone run called job.errors.capture", Label(testsupport.Op("job.errors.capture")), "job.errors.capture"),
		Entry("the milestone run called job.update", Label(testsupport.Op("job.update")), "job.update"),
		Entry("the milestone run called logs.chunk.upload", Label(testsupport.Op("logs.chunk.upload")), "logs.chunk.upload"),
		Entry("the milestone run called artifacts.batch.create", Label(testsupport.Op("artifacts.batch.create")), "artifacts.batch.create"),
		Entry("the milestone run called artifacts.batch.update", Label(testsupport.Op("artifacts.batch.update")), "artifacts.batch.update"),
		Entry("the milestone run called artifacts.search", Label(testsupport.Op("artifacts.search")), "artifacts.search"),
		Entry("the milestone run called pipeline.upload", Label(testsupport.Op("pipeline.upload")), "pipeline.upload"),
		Entry("the milestone run called pipeline.upload_status", Label(testsupport.Op("pipeline.upload_status")), "pipeline.upload_status"),
		Entry("the milestone run called metadata.set", Label(testsupport.Op("metadata.set")), "metadata.set"),
		Entry("the milestone run called metadata.set_batch", Label(testsupport.Op("metadata.set_batch")), "metadata.set_batch"),
		Entry("the milestone run called metadata.get", Label(testsupport.Op("metadata.get")), "metadata.get"),
		Entry("the milestone run called metadata.exists", Label(testsupport.Op("metadata.exists")), "metadata.exists"),
		Entry("the milestone run called metadata.keys", Label(testsupport.Op("metadata.keys")), "metadata.keys"),
		Entry("the milestone run called annotations.create", Label(testsupport.Op("annotations.create")), "annotations.create"),
		Entry("the milestone run called annotations.remove", Label(testsupport.Op("annotations.remove")), "annotations.remove"),
		Entry("the milestone run called step.export", Label(testsupport.Op("step.export")), "step.export"),
		Entry("the milestone run called step.update", Label(testsupport.Op("step.update")), "step.update"),
		Entry("the milestone run called step.cancel", Label(testsupport.Op("step.cancel")), "step.cancel"),
		Entry("the milestone run called build.cancel", Label(testsupport.Op("build.cancel")), "build.cancel"),
		Entry("the milestone run called secrets.get", Label(testsupport.Op("secrets.get")), "secrets.get"),
		Entry("the milestone run called oidc.token", Label(testsupport.Op("oidc.token")), "oidc.token"),
		Entry("the milestone run called cache.registry.get", Label(testsupport.Op("cache.registry.get")), "cache.registry.get"),
		Entry("the milestone run called cache.entry.peek", Label(testsupport.Op("cache.entry.peek")), "cache.entry.peek"),
		Entry("the milestone run called cache.entry.create", Label(testsupport.Op("cache.entry.create")), "cache.entry.create"),
		Entry("the milestone run called cache.entry.commit", Label(testsupport.Op("cache.entry.commit")), "cache.entry.commit"),
		Entry("the milestone run called cache.entry.retrieve", Label(testsupport.Op("cache.entry.retrieve")), "cache.entry.retrieve"),
		Entry("the milestone run called cache.entry.expire", Label(testsupport.Op("cache.entry.expire")), "cache.entry.expire"),
		Entry("the milestone run called cache.entry.confirm", Label(testsupport.Op("cache.entry.confirm")), "cache.entry.confirm"),
	)
})
