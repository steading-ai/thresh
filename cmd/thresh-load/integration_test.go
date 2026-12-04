package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/devroute"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/exec/synthetic"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

var _ = Describe("Synthetic agents in the stack", Ordered, Label(testsupport.Integration, "synthetic", testsupport.Req(36)), func() {
	var (
		e     devstack.Endpoints
		root  string
		table *store.Table
	)

	BeforeAll(func(ctx SpecContext) {
		e = stack.Use(ctx, "edge", "api", "reactor", "synthetic")
		var err error
		root, err = devstack.Root()
		Expect(err).NotTo(HaveOccurred())
		for _, kv := range e.Env() {
			k, v, _ := strings.Cut(kv, "=")
			was, had := os.LookupEnv(k)
			Expect(os.Setenv(k, v)).To(Succeed())
			DeferCleanup(func() {
				if had {
					_ = os.Setenv(k, was)
				} else {
					_ = os.Unsetenv(k)
				}
			})
		}
		table, err = store.Open(ctx, store.Options{Table: defs.Thresh.Name})
		Expect(err).NotTo(HaveOccurred())
		f, err := config.Load("../../config/dev.yaml")
		Expect(err).NotTo(HaveOccurred())
		Expect((&config.Service{Store: items.Config{Table: table}}).Seed(ctx, f)).To(Succeed())
	})

	// dev sends a development route request and decodes its JSON answer
	// into out, or returns the body when out is nil.
	dev := func(ctx context.Context, method, path string, body, out any) []byte {
		GinkgoHelper()
		var rd io.Reader
		if body != nil {
			data, err := json.Marshal(body)
			Expect(err).NotTo(HaveOccurred())
			rd = bytes.NewReader(data)
		}
		r, err := http.NewRequestWithContext(ctx, method, e.Gateway+devroute.Prefix+path, rd)
		Expect(err).NotTo(HaveOccurred())
		r.Header.Set("Authorization", "Bearer thresh-dev")
		res, err := http.DefaultClient.Do(r)
		Expect(err).NotTo(HaveOccurred())
		defer func() { _ = res.Body.Close() }()
		data, err := io.ReadAll(res.Body)
		Expect(err).NotTo(HaveOccurred())
		Expect(res.StatusCode/100).To(Equal(2), "%s %s: %d %s", method, path, res.StatusCode, data)
		if out != nil {
			Expect(json.Unmarshal(data, out)).To(Succeed())
		}
		return data
	}

	submit := func(ctx context.Context, yaml string) devroute.SubmitResponse {
		GinkgoHelper()
		var s devroute.SubmitResponse
		dev(ctx, http.MethodPost, "builds", devroute.SubmitRequest{Pipeline: "hello", YAML: yaml}, &s)
		return s
	}

	buildState := func(ctx context.Context, id string) func() string {
		return func() string {
			var b devroute.BuildResponse
			dev(ctx, http.MethodGet, "builds/"+id, nil, &b)
			return b.State
		}
	}

	job := func(ctx context.Context, id string) devroute.Job {
		GinkgoHelper()
		var j devroute.Job
		dev(ctx, http.MethodGet, "jobs/"+id, nil, &j)
		return j
	}

	// stored is a job's whole log as the route reads it.
	stored := func(ctx context.Context, id string) []byte {
		GinkgoHelper()
		var out []byte
		for {
			page := dev(ctx, http.MethodGet, "jobs/"+id+"/log?offset="+strconv.Itoa(len(out)), nil, nil)
			if len(page) == 0 {
				return out
			}
			out = append(out, page...)
		}
	}

	item := func(ctx context.Context, id string) items.Job {
		GinkgoHelper()
		it, err := table.Get(ctx, items.JobKey(id), true)
		Expect(err).NotTo(HaveOccurred())
		j, err := items.Decode[items.Job](it)
		Expect(err).NotTo(HaveOccurred())
		return j
	}

	// driverKnows is whether the load driver still runs environment envID.
	driverKnows := func(ctx context.Context, envID string) func() int {
		return func() int {
			r, err := http.NewRequestWithContext(ctx, http.MethodGet, driverURL(ctx, root, e.Project)+"/v1/environments/"+envID, nil)
			Expect(err).NotTo(HaveOccurred())
			res, err := http.DefaultClient.Do(r)
			Expect(err).NotTo(HaveOccurred())
			_ = res.Body.Close()
			return res.StatusCode
		}
	}

	envState := func(ctx context.Context, envID string) func() state.EnvState {
		return func() state.EnvState {
			env, err := items.Provisioning{Table: table}.Env(ctx, envID)
			Expect(err).NotTo(HaveOccurred())
			return env.State
		}
	}

	It("runs 20 normal jobs through the gateway, each passing with its log stored in order and its environment terminated", Label(
		testsupport.Op("agent.register"), testsupport.Op("job.acquire"), testsupport.Op("job.start"), testsupport.Op("logs.chunk.upload"),
		testsupport.Op("job.finish"), testsupport.Op("dispatch.ping"), testsupport.Op("agent.disconnect"),
	), func(ctx SpecContext) {
		const jobs, seconds, rate = 20, 3, 2000
		var yaml strings.Builder
		yaml.WriteString("steps:\n")
		for i := range jobs {
			fmt.Fprintf(&yaml, "  - key: s%d\n    command: synthetic:normal:%ds:%dbps\n    agents: {queue: synthetic}\n", i, seconds, rate)
		}
		s := submit(ctx, yaml.String())
		Expect(s.JobIDs).To(HaveLen(jobs))
		Eventually(buildState(ctx, s.BuildID)).WithTimeout(4 * time.Minute).WithPolling(2 * time.Second).Should(Equal(string(state.BuildPassed)))

		for _, id := range s.JobIDs {
			Expect(job(ctx, id)).To(And(HaveField("State", string(state.JobFinished)), HaveField("ExitStatus", "0")))
			Expect(stored(ctx, id)).To(Equal(synthetic.Log(id, seconds*rate)), "job %s's log", id)
			Eventually(envState(ctx, item(ctx, id).EnvID)).WithTimeout(time.Minute).Should(Equal(state.EnvTerminated), "job %s's environment", id)
			Expect(driverKnows(ctx, item(ctx, id).EnvID)()).To(Equal(http.StatusNotFound), "job %s's agent stopped in the driver", id)
		}

		By("finding every operation of every job in the edge's request log, which only the gateway reaches")
		ops := edgeOps(ctx, root, e.Project, s.JobIDs)
		for _, id := range s.JobIDs {
			Expect(ops[id]).To(ContainElements(
				"agent.register", "job.acquire", "job.start", "logs.chunk.upload", "job.finish", "dispatch.ping", "agent.disconnect",
			), "job %s", id)
		}
	}, SpecTimeout(6*time.Minute))

	It("takes a duplicated finish, a repeated acquire and a failing job through the real edge", Label(testsupport.Op("job.finish"), testsupport.Op("job.acquire")), func(ctx SpecContext) {
		s := submit(ctx, "steps:\n"+
			"  - {key: twice, command: \"synthetic:duplicate_finish:1s\", agents: {queue: synthetic}}\n"+
			"  - {key: slow, command: \"synthetic:slow_acquire:2s:1s\", agents: {queue: synthetic}}\n"+
			"  - {key: fails, command: \"synthetic:fail:3:1s\", agents: {queue: synthetic}}\n")
		Expect(s.JobIDs).To(HaveLen(3))
		Eventually(buildState(ctx, s.BuildID)).WithTimeout(2 * time.Minute).WithPolling(time.Second).Should(Equal(string(state.BuildFailed)))
		for i, exit := range []string{"0", "0", "3"} {
			Expect(job(ctx, s.JobIDs[i])).To(And(HaveField("State", string(state.JobFinished)), HaveField("ExitStatus", exit)), "step %d", i)
		}
		ops := edgeOps(ctx, root, e.Project, s.JobIDs)
		count := func(id, op string) int {
			n := 0
			for _, o := range ops[id] {
				if o == op {
					n++
				}
			}
			return n
		}
		Expect(count(s.JobIDs[0], "job.finish")).To(Equal(2), "the edge accepted the repeated finish")
		Expect(count(s.JobIDs[1], "job.acquire")).To(Equal(2), "the edge accepted the repeated acquire")
	}, SpecTimeout(3*time.Minute))

	It("tears down an environment on the default backend while the load driver can't be reached", Label(testsupport.Req(4)), func(ctx SpecContext) {
		compose := func(ctx context.Context, args ...string) {
			GinkgoHelper()
			cmd := exec.CommandContext(ctx, "docker", append([]string{"compose", "--project-name", e.Project, "--profile", "synthetic"}, args...)...)
			cmd.Dir = root
			out, err := cmd.CombinedOutput()
			Expect(err).NotTo(HaveOccurred(), string(out))
		}
		compose(ctx, "stop", "thresh-load")
		DeferCleanup(func(ctx SpecContext) { compose(ctx, "up", "--detach", "--wait", "--no-deps", "thresh-load") }, NodeTimeout(time.Minute))

		s := submit(ctx, "steps:\n  - {key: ordinary, command: \"true\"}\n")
		Expect(s.JobIDs).To(HaveLen(1))
		id := s.JobIDs[0]
		var envID string
		Eventually(func() string { envID = item(ctx, id).EnvID; return envID }).WithTimeout(time.Minute).ShouldNot(BeEmpty())
		dev(ctx, http.MethodPost, "builds/"+s.BuildID+"/cancel", devroute.CancelRequest{Reason: "teardown without the driver"}, nil)
		Eventually(envState(ctx, envID)).WithTimeout(time.Minute).Should(Equal(state.EnvTerminated))
	}, SpecTimeout(3*time.Minute))

	It("loses a job whose agent crashes after start, with exit -1, and retries it as its rule says", Label(testsupport.Req(21)), func(ctx SpecContext) {
		s := submit(ctx, "steps:\n  - key: crash\n    command: synthetic:crash_after:start\n    agents: {queue: synthetic}\n"+
			"    retry: {automatic: [{exit_status: -1, limit: 1}]}\n")
		Expect(s.JobIDs).To(HaveLen(1))
		first := s.JobIDs[0]
		Eventually(buildState(ctx, s.BuildID)).WithTimeout(3 * time.Minute).WithPolling(2 * time.Second).Should(Equal(string(state.BuildFailed)))

		Expect(job(ctx, first)).To(And(HaveField("State", string(state.JobLost)), HaveField("ExitStatus", "-1")))
		retried := item(ctx, first).RetriedBy
		Expect(retried).NotTo(BeEmpty(), "the rule retried the lost job")
		Expect(item(ctx, retried)).To(And(HaveField("RetryOf", first), HaveField("Attempt", uint64(2))))
		Expect(job(ctx, retried)).To(And(HaveField("State", string(state.JobLost)), HaveField("ExitStatus", "-1")))
		Expect(item(ctx, retried).RetriedBy).To(BeEmpty(), "the rule's limit is 1")
		for _, id := range []string{first, retried} {
			Eventually(envState(ctx, item(ctx, id).EnvID)).WithTimeout(time.Minute).Should(Equal(state.EnvTerminated))
		}
	}, SpecTimeout(4*time.Minute))
})

// driverURL is the load driver's control API in project's stack, at the
// host port Compose published.
func driverURL(ctx context.Context, root, project string) string {
	GinkgoHelper()
	cmd := exec.CommandContext(ctx, "docker", "compose", "--project-name", project, "--profile", "synthetic", "port", "thresh-load", "8090")
	cmd.Dir = root
	out, err := cmd.Output()
	Expect(err).NotTo(HaveOccurred())
	return "http://" + strings.TrimSpace(string(out))
}

// edgeOps reads the edge's request log in project's stack and returns,
// for each of jobIDs, the operations its environment's agent sent. An
// access record names the job only for a job or registration credential,
// so the environment's ID, which every record names, ties the rest to it.
func edgeOps(ctx context.Context, root, project string, jobIDs []string) map[string][]string {
	GinkgoHelper()
	cmd := exec.CommandContext(ctx, "docker", "compose", "--project-name", project, "logs", "--no-color", "--no-log-prefix", "edge")
	cmd.Dir = root
	var out, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &stderr
	Expect(cmd.Run()).To(Succeed(), stderr.String())

	type record struct {
		Msg     string `json:"msg"`
		Message string `json:"message"`
		Op      string `json:"op"`
		Status  int    `json:"status"`
		EnvID   string `json:"env_id"`
		JobID   string `json:"job_id"`
	}
	wanted := map[string]bool{}
	for _, id := range jobIDs {
		wanted[id] = true
	}
	var records []record
	envJob := map[string]string{}
	sc := bufio.NewScanner(&out)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		var r record
		if json.Unmarshal(sc.Bytes(), &r) != nil || (r.Msg != "edge request" && r.Message != "edge request") || r.EnvID == "" {
			continue
		}
		records = append(records, r)
		if wanted[r.JobID] {
			envJob[r.EnvID] = r.JobID
		}
	}
	Expect(sc.Err()).NotTo(HaveOccurred())
	ops := map[string][]string{}
	for _, r := range records {
		if id, ok := envJob[r.EnvID]; ok && r.Status/100 == 2 {
			ops[id] = append(ops[id], r.Op)
		}
	}
	return ops
}
