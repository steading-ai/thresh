package e2e_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("Milestone 5: Thresh end to end through the CLI and MCP", Serial, Label(testsupport.Acceptance, testsupport.E2E, "milestone:m5", testsupport.Req(29), testsupport.Req(30), testsupport.Req(31), testsupport.Req(32), testsupport.Req(33)), func() {
	milestone5("the CLI", func(_ SpecContext, endpoint, token string) surface { return cli{endpoint, token} })
	milestone5("MCP", func(ctx SpecContext, endpoint, token string) surface { return newMCPServer(ctx, endpoint, token) })
})

// milestone5 runs the milestone's flow through one surface: an operator
// configures, a submit token builds, a read token watches, and each
// token's forbidden calls are refused with the target unchanged. Every
// step is a call through the surface; only the first operator token comes
// from thresh-dev, as docs/development.md bootstraps one.
func milestone5(name string, open func(ctx SpecContext, endpoint, token string) surface) {
	slug := "m5-" + strings.ToLower(strings.ReplaceAll(name, " ", "-"))
	Describe("through "+name, Ordered, func() {
		var (
			c                           *cutter
			operator, submitter, reader surface
			cluster, buildQueue         string
			holdQueue, build            string
			// events are the cursors of the build's events the read token
			// has watched, and after the cursor its watch resumes from.
			events []string
			after  string
		)

		// ok calls tool through on and expects it to succeed.
		ok := func(ctx context.Context, on surface, tool string, req map[string]any) map[string]any {
			GinkgoHelper()
			res, refused := on.call(ctx, tool, req)
			Expect(refused).To(BeNil(), "%s: %+v", tool, refused)
			return res
		}
		// refused calls tool through on and expects permission_denied.
		refused := func(ctx context.Context, on surface, tool string, req map[string]any) {
			GinkgoHelper()
			_, r := on.call(ctx, tool, req)
			Expect(r).NotTo(BeNil(), "%s was allowed", tool)
			Expect(r.Reason).To(Equal("permission_denied"), "%s: %+v", tool, r)
		}
		// job returns the build's latest attempt of the step with key.
		job := func(ctx context.Context, key string) map[string]any {
			GinkgoHelper()
			var found map[string]any
			for _, j := range list(ok(ctx, reader, "list_jobs", map[string]any{"build_id": build, "page_size": 100}), "jobs") {
				if text(j, "step_key") == key && (found == nil || number(j, "attempt") > number(found, "attempt")) {
					found = j
				}
			}
			Expect(found).NotTo(BeNil(), "no job of step %s", key)
			return found
		}
		// buildState waits for the build to reach one of states.
		buildState := func(ctx SpecContext, timeout time.Duration, states ...string) {
			GinkgoHelper()
			Eventually(ctx, func() string {
				return enum(ok(ctx, reader, "get_build", map[string]any{"build_id": build}), "build", "state")
			}).WithTimeout(timeout).WithPolling(time.Second).Should(BeElementOf(states))
		}

		BeforeAll(func(ctx SpecContext) {
			c = newCutter()
			operate := strings.TrimSpace(threshDev(ctx, "bootstrap-token", "-scopes", "operate", "-description", "m5_test.go "+name))
			operator = open(ctx, c.endpoint(), operate)
			// The operator issues the submit and read tokens. Their MCP
			// servers are started here, not in a spec, since a server
			// stops with the node that started it.
			bearer := func(scope string) string {
				res := ok(ctx, operator, "create_token", map[string]any{"token": map[string]any{"description": "m5_test.go " + name, "scope": scope}})
				Expect(text(res, "bearer")).NotTo(BeEmpty())
				return text(res, "bearer")
			}
			submitter, reader = open(ctx, c.endpoint(), bearer("SCOPE_SUBMIT")), open(ctx, c.endpoint(), bearer("SCOPE_READ"))
		})

		It("configures a cluster, two queues with limits and a pipeline with an operator token", func(ctx SpecContext) {
			cluster = text(ok(ctx, operator, "create_cluster", map[string]any{"cluster": map[string]any{"name": slug}}), "cluster", "cluster_id")
			Expect(cluster).NotTo(BeEmpty())
			image, err := os.ReadFile(filepath.Join(s.Root, "images", "agent", "TAG"))
			Expect(err).NotTo(HaveOccurred())
			queue := func(key string, isDefault bool) string {
				res := ok(ctx, operator, "create_queue", map[string]any{"queue": map[string]any{
					"cluster_id": cluster, "key": key, "cluster_default": isDefault,
					"template": map[string]any{"image": strings.TrimSpace(string(image)), "vcpu_millis": 1000, "memory_mib": 2048, "disk_mib": 10240, "arch": runtime.GOARCH},
				}})
				return text(res, "queue", "queue_id")
			}
			buildQueue, holdQueue = queue("build", true), queue("hold", false)
			limits := ok(ctx, operator, "set_limits", map[string]any{"limits": []any{
				map[string]any{"scope": "LIMIT_SCOPE_QUEUE", "queue_id": buildQueue, "max_environments": 2},
				map[string]any{"scope": "LIMIT_SCOPE_QUEUE", "queue_id": holdQueue, "max_environments": 1},
			}})
			Expect(list(limits, "limits")).To(HaveLen(2))
			ok(ctx, operator, "create_pipeline", map[string]any{"pipeline": map[string]any{
				"slug": slug, "cluster_id": cluster, "repository": "git://git/fixture.git", "default_branch": "main",
			}})

			By("refusing configuration and tokens to the submit and read tokens, leaving everything as it was")
			for _, on := range []surface{submitter, reader} {
				refused(ctx, on, "create_token", map[string]any{"token": map[string]any{"description": "refused " + name, "scope": "SCOPE_READ"}})
				refused(ctx, on, "create_cluster", map[string]any{"cluster": map[string]any{"name": slug + "-refused"}})
				refused(ctx, on, "create_pipeline", map[string]any{"pipeline": map[string]any{"slug": slug + "-refused", "cluster_id": cluster, "repository": "git://git/fixture.git"}})
				refused(ctx, on, "create_queue", map[string]any{"queue": map[string]any{"cluster_id": cluster, "key": "refused"}})
				refused(ctx, on, "set_limits", map[string]any{"limits": []any{map[string]any{"scope": "LIMIT_SCOPE_QUEUE", "queue_id": holdQueue, "max_environments": 2}}})
			}
			for _, t := range list(ok(ctx, operator, "list_tokens", map[string]any{"page_size": 100}), "tokens") {
				Expect(text(t, "description")).NotTo(Equal("refused "+name), "no token was issued")
			}
			for _, cl := range list(ok(ctx, operator, "list_clusters", map[string]any{"page_size": 100}), "clusters") {
				Expect(text(cl, "name")).NotTo(Equal(slug+"-refused"), "no cluster was created")
			}
			_, missing := operator.call(ctx, "get_pipeline", map[string]any{"slug": slug + "-refused"})
			Expect(missing).NotTo(BeNil(), "no pipeline was created")
			Expect(missing.Reason).To(Equal("not_found"))
			Expect(list(ok(ctx, operator, "list_queues", map[string]any{"cluster_id": cluster}), "queues")).To(HaveLen(2))
			limited := false
			for _, u := range list(ok(ctx, operator, "get_limits", map[string]any{"queue_id": holdQueue}), "limits") {
				if enum(u, "scope") == "queue" {
					Expect(number(u, "max_environments")).To(Equal(int64(1)))
					limited = true
				}
			}
			Expect(limited).To(BeTrue(), "get_limits answered the hold queue's limit")
		}, SpecTimeout(2*time.Minute))

		It("submits a build with a block step with a submit token", func(ctx SpecContext) {
			yaml, err := os.ReadFile(filepath.Join(s.Root, "test", "e2e", "testdata", "m5.yml"))
			Expect(err).NotTo(HaveOccurred())
			refused(ctx, reader, "submit_build", map[string]any{"pipeline_slug": slug, "message": "refused", "pipeline_yaml": string(yaml)})
			build = text(ok(ctx, submitter, "submit_build", map[string]any{"pipeline_slug": slug, "message": "m5_test.go " + name, "pipeline_yaml": string(yaml)}), "build", "build_id")
			Expect(build).NotTo(BeEmpty())
			// ListBuilds reads an index, which lags a moment behind a
			// submission (docs/api.md).
			Eventually(ctx, func() []map[string]any {
				return list(ok(ctx, reader, "list_builds", map[string]any{"pipeline_slug": slug}), "builds")
			}).WithTimeout(30*time.Second).WithPolling(time.Second).Should(HaveLen(1), "the read token's submission made nothing")
			Consistently(ctx, func() []string {
				var ids []string
				for _, b := range list(ok(ctx, reader, "list_builds", map[string]any{"pipeline_slug": slug}), "builds") {
					ids = append(ids, text(b, "build_id"))
				}
				return ids
			}).WithTimeout(3*time.Second).WithPolling(time.Second).Should(Equal([]string{build}), "the read token's submission made nothing")
		}, SpecTimeout(time.Minute))

		It("tails a log with a read token, resuming once after a forced disconnect, and watches events until the block step is blocked", Label(testsupport.Req(10), testsupport.Req(33)), func(ctx SpecContext) {
			By("tailing count's log, cut once line 0300 has arrived")
			Eventually(ctx, func() string { return enum(job(ctx, "count"), "state") }).
				WithTimeout(3 * time.Minute).WithPolling(time.Second).Should(Equal("running"))
			count := text(job(ctx, "count"), "job_id")
			var cuts atomic.Int64
			tailed := reader.tail(ctx, count, func() { cuts.Add(int64(c.cut())) })
			Expect(cuts.Load()).To(BeNumerically(">", 0), "the cut closed a connection")
			Expect(string(tailed)).To(Equal(string(logThrough(ctx, reader, count))), "the tail is the log, byte for byte")
			Expect(tailed).To(ContainSubstring("line 1000"))

			By("watching the build's events from the start until its block step is blocked")
			for done := false; !done; {
				msgs, cursor, err := reader.watch(ctx, "watch_events", map[string]any{"build_id": build}, after)
				Expect(err).NotTo(HaveOccurred())
				events = append(events, eventCursors(msgs)...)
				after = cursor
				done = slices.ContainsFunc(msgs, func(m map[string]any) bool {
					return text(m, "event", "job", "step_key") == "release" && enum(m, "event", "job", "state") == "blocked"
				})
			}
			Expect(after).NotTo(BeEmpty())

			By("refusing the read token's unblock and cancel, leaving the build blocked")
			release := text(job(ctx, "release"), "job_id")
			refused(ctx, reader, "unblock_job", map[string]any{"job_id": release})
			refused(ctx, reader, "cancel_build", map[string]any{"build_id": build})
			Expect(enum(job(ctx, "release"), "state")).To(Equal("blocked"))
			Expect(enum(ok(ctx, reader, "get_build", map[string]any{"build_id": build}), "build", "state")).NotTo(BeElementOf("canceling", "canceled"))
		}, SpecTimeout(8*time.Minute))

		It("unblocks the build with the submit token, which the read token's watch follows to its end, resuming once after a forced disconnect", Label(testsupport.Req(33)), func(ctx SpecContext) {
			ok(ctx, submitter, "unblock_job", map[string]any{"job_id": text(job(ctx, "release"), "job_id")})

			By("following the events on from where the watch stopped, cut a second into the first read")
			var cuts atomic.Int64
			broken, resumedFrom, resumed := false, "", 0
			for done := false; !done; {
				from := after
				var timer *time.Timer
				if !broken {
					timer = time.AfterFunc(time.Second, func() { cuts.Add(int64(c.cut())) })
				} else if resumedFrom == "" {
					resumedFrom = from
				}
				msgs, cursor, err := reader.watch(ctx, "watch_events", map[string]any{"build_id": build}, from)
				if timer != nil {
					timer.Stop()
				}
				got := eventCursors(msgs)
				events = append(events, got...)
				if broken {
					resumed += len(got)
				}
				after = cursor
				done = slices.ContainsFunc(msgs, func(m map[string]any) bool {
					return enum(m, "event", "build", "state") == "failed"
				})
				if err != nil {
					Expect(timer).NotTo(BeNil(), "only the cut breaks a stream off: %v", err)
					broken = true
				}
			}
			Expect(broken).To(BeTrue(), "the cut broke a read off")
			Expect(cuts.Load()).To(BeNumerically(">", 0))
			Expect(resumedFrom).NotTo(BeEmpty(), "the read after the cut resumed from a cursor")
			Expect(resumed).To(BeNumerically(">", 0), "the resumed reads delivered the build's later events")

			By("reading the build's events again in one pass from the start, which match the watch's, every one once and in order")
			var whole []string
			last := events[len(events)-1]
			for from := ""; !slices.Contains(whole, last); {
				msgs, cursor, err := reader.watch(ctx, "watch_events", map[string]any{"build_id": build}, from)
				Expect(err).NotTo(HaveOccurred())
				whole = append(whole, eventCursors(msgs)...)
				from = cursor
			}
			Expect(whole[:slices.Index(whole, last)+1]).To(Equal(events))

			buildState(ctx, time.Minute, "failed")
			Expect(enum(job(ctx, "artifact"), "state")).To(Equal("finished"))
			Expect(number(job(ctx, "artifact"), "exit_status")).To(Equal(int64(0)))
			Expect(number(job(ctx, "flaky"), "exit_status")).NotTo(Equal(int64(0)))
		}, SpecTimeout(6*time.Minute))

		It("fetches the uploaded artifact, whose checksum matches", func(ctx SpecContext) {
			arts := list(ok(ctx, reader, "list_artifacts", map[string]any{"build_id": build, "path_glob": "m5.txt"}), "artifacts")
			Expect(arts).To(HaveLen(1))
			url := text(ok(ctx, reader, "get_artifact_download_url", map[string]any{"build_id": build, "artifact_id": text(arts[0], "artifact_id")}), "url")
			body := fetchPresigned(ctx, url)
			Expect(string(body)).To(Equal("milestone 5\n"))
			sum := sha256.Sum256(body)
			Expect(hex.EncodeToString(sum[:])).To(Equal(text(arts[0], "sha256")))
		}, SpecTimeout(time.Minute))

		It("retries the failed job with the submit token, and the build passes", func(ctx SpecContext) {
			first := job(ctx, "flaky")
			failed := text(first, "job_id")
			refused(ctx, reader, "retry_job", map[string]any{"job_id": failed})
			Expect(text(job(ctx, "flaky"), "job_id")).To(Equal(failed), "the read token's retry made no attempt")
			retry := ok(ctx, submitter, "retry_job", map[string]any{"job_id": failed})
			Expect(text(retry, "job", "retry_of")).To(Equal(failed))
			buildState(ctx, 5*time.Minute, "passed")
			Expect(number(job(ctx, "flaky"), "attempt")).To(Equal(number(first, "attempt") + 1))
			Expect(number(job(ctx, "flaky"), "exit_status")).To(Equal(int64(0)))
		}, SpecTimeout(6*time.Minute))

		It("inspects capacity and terminates an idle environment with the operator token", Label(testsupport.Req(22)), func(ctx SpecContext) {
			yaml, err := os.ReadFile(filepath.Join(s.Root, "test", "e2e", "testdata", "m5-idle.yml"))
			Expect(err).NotTo(HaveOccurred())
			idle := text(ok(ctx, submitter, "submit_build", map[string]any{"pipeline_slug": slug, "message": "m5_test.go idle", "pipeline_yaml": string(yaml)}), "build", "build_id")

			var env map[string]any
			Eventually(ctx, func(g Gomega) {
				envs := list(ok(ctx, operator, "list_environments", map[string]any{"queue_id": holdQueue}), "environments")
				g.Expect(envs).To(HaveLen(1))
				g.Expect(enum(envs[0], "state")).To(Equal("bound"))
				env = envs[0]
			}).WithTimeout(3 * time.Minute).WithPolling(time.Second).Should(Succeed())
			usage := func() int64 {
				for _, u := range list(ok(ctx, operator, "get_usage", map[string]any{"queue_id": holdQueue}), "usages") {
					if enum(u, "limit", "scope") == "queue" {
						return number(u, "in_use")
					}
				}
				Fail("no usage of the hold queue")
				return 0
			}
			Expect(usage()).To(Equal(int64(1)))

			By("refusing the submit and read tokens' terminate, leaving the environment bound")
			id := text(env, "environment_id")
			refused(ctx, submitter, "terminate_environment", map[string]any{"environment_id": id})
			refused(ctx, reader, "terminate_environment", map[string]any{"environment_id": id})
			Expect(enum(ok(ctx, operator, "get_environment", map[string]any{"environment_id": id}), "environment", "state")).To(Equal("bound"))

			ok(ctx, operator, "terminate_environment", map[string]any{"environment_id": id})
			Eventually(ctx, func() string {
				return enum(ok(ctx, operator, "get_environment", map[string]any{"environment_id": id}), "environment", "state")
			}).WithTimeout(3 * time.Minute).WithPolling(time.Second).Should(Equal("terminated"))
			Expect(enum(ok(ctx, reader, "get_job", map[string]any{"job_id": text(env, "job_id")}), "job", "state")).To(Equal("lost"))
			Eventually(ctx, usage).WithTimeout(time.Minute).WithPolling(time.Second).Should(Equal(int64(0)))
			Eventually(ctx, func() string {
				return enum(ok(ctx, reader, "get_build", map[string]any{"build_id": idle}), "build", "state")
			}).WithTimeout(time.Minute).WithPolling(time.Second).Should(Equal("failed"))
		}, SpecTimeout(6*time.Minute))
	})
}

// eventCursors returns the cursor of each message of msgs that carries an
// event.
func eventCursors(msgs []map[string]any) []string {
	var out []string
	for _, m := range msgs {
		if field(m, "event") != nil {
			out = append(out, text(m, "cursor"))
		}
	}
	return out
}

// logThrough reads a job's whole log through a surface's get_log.
func logThrough(ctx context.Context, on surface, job string) []byte {
	GinkgoHelper()
	var got []byte
	for offset := int64(0); ; {
		res, refused := on.call(ctx, "get_log", map[string]any{"job_id": job, "offset": offset})
		Expect(refused).To(BeNil())
		got = append(got, bytesOf(res, "content")...)
		next := number(res, "next_offset")
		if next == offset && res["complete"] == true {
			return got
		}
		offset = next
	}
}
