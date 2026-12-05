package main_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/onsi/gomega/gexec"

	"github.com/steading-ai/thresh/internal/creds/apitoken"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/ids"
	"github.com/steading-ai/thresh/internal/exec/synthetic"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

// gate is a pipeline whose only job blocks until it is unblocked, so a
// build of it reaches a state without an agent.
const gate = "steps:\n  - block: Release\n    key: release\n"

// maxResultBytes bounds one MCP tool result in these specs: a build or a
// page of them is far smaller.
const maxResultBytes = 64 << 10

var _ = Describe("The thresh binary against the stack", Ordered, Label(testsupport.Integration, testsupport.Req(29), testsupport.Req(31)), func() {
	var (
		bin, gateway       string
		submitTok, operate string
	)

	BeforeAll(func(ctx SpecContext) {
		e := stack.Use(ctx, "edge", "api", "reactor", "synthetic")
		for _, kv := range e.Env() {
			k, v, _ := strings.Cut(kv, "=")
			GinkgoT().Setenv(k, v)
		}
		gateway = e.Gateway
		table, err := store.Open(ctx, store.Options{Table: defs.Thresh.Name})
		Expect(err).NotTo(HaveOccurred())
		f, err := config.Load("../../config/dev.yaml")
		Expect(err).NotTo(HaveOccurred())
		Expect((&config.Service{Store: items.Config{Table: table}}).Seed(ctx, f)).To(Succeed())
		tokens := &apitoken.Service{Store: items.APITokens{Table: table}, NewID: func() string { return ids.ULID(time.Now()) }}
		_, submitTok, err = tokens.Issue(ctx, apitoken.Token{Description: "cmd/thresh integration_test.go", Scope: apitoken.Submit}, nil)
		Expect(err).NotTo(HaveOccurred())
		_, operate, err = tokens.Issue(ctx, apitoken.Token{Description: "cmd/thresh integration_test.go", Scope: apitoken.Operate}, nil)
		Expect(err).NotTo(HaveOccurred())
		bin, err = gexec.Build("github.com/steading-ai/thresh/cmd/thresh")
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(gexec.CleanupBuildArtifacts)
	})

	// thresh runs the binary with token, or none when it is empty, and
	// returns its exit code, stdout and stderr.
	thresh := func(ctx context.Context, token string, args ...string) (int, string, string) {
		GinkgoHelper()
		cmd := exec.CommandContext(ctx, bin, args...)
		cmd.Env = append(os.Environ(), "THRESH_ENDPOINT="+gateway, "THRESH_TOKEN="+token)
		var out, errOut bytes.Buffer
		cmd.Stdout, cmd.Stderr = &out, &errOut
		err := cmd.Run()
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			return exit.ExitCode(), out.String(), errOut.String()
		}
		Expect(err).NotTo(HaveOccurred())
		return 0, out.String(), errOut.String()
	}

	decode := func(s string) map[string]any {
		GinkgoHelper()
		var m map[string]any
		Expect(json.Unmarshal([]byte(strings.TrimSpace(s)), &m)).To(Succeed(), s)
		return m
	}

	field := func(m map[string]any, path ...string) any {
		var v any = m
		for _, p := range path {
			v = v.(map[string]any)[p]
		}
		return v
	}

	It("submits a build, shows it, and follows a job's log until the job finishes", func(ctx SpecContext) {
		const seconds, rate = 2, 200
		yaml := fmt.Sprintf("steps:\n  - command: synthetic:normal:%ds:%dbps\n    agents: {queue: synthetic}\n", seconds, rate)
		code, out, errOut := thresh(ctx, submitTok, "build", "submit", "--pipeline-slug", "hello", "--branch", "main", "--commit", "HEAD", "--pipeline-yaml", yaml, "-o", "json")
		Expect(code).To(Equal(0), errOut)
		Expect(strings.Count(out, "\n")).To(Equal(1), "one line of JSON")
		submitted := decode(out)
		id, _ := field(submitted, "build", "build_id").(string)
		Expect(id).NotTo(BeEmpty(), out)
		Expect(submitted).To(HaveKey("request_id"), "the minted idempotency key is shown")

		code, out, errOut = thresh(ctx, submitTok, "build", "get", "--build-id", id, "-o", "json")
		Expect(code).To(Equal(0), errOut)
		Expect(field(decode(out), "build", "state")).To(BeElementOf("scheduled", "running", "passed"))

		var job string
		Eventually(ctx, func(g Gomega) {
			code, out, errOut := thresh(ctx, submitTok, "jobs", "list", "--build-id", id, "-o", "json")
			g.Expect(code).To(Equal(0), errOut)
			jobs, _ := decode(out)["jobs"].([]any)
			g.Expect(jobs).To(HaveLen(1))
			job, _ = jobs[0].(map[string]any)["job_id"].(string)
		}).WithTimeout(time.Minute).WithPolling(500 * time.Millisecond).Should(Succeed())

		code, out, errOut = thresh(ctx, submitTok, "log", "watch", job, "-o", "text")
		Expect(code).To(Equal(0), errOut)
		Expect(out).To(Equal(string(synthetic.Log(job, seconds*rate))), "every byte of the log, once, in order")
	}, SpecTimeout(3*time.Minute))

	It("issues a read token, which build submit refuses with the reason and next step", Label(testsupport.Req(34)), func(ctx SpecContext) {
		code, out, errOut := thresh(ctx, operate, "token", "create", "--description", "read-only spec", "--scope", "read", "-o", "json")
		Expect(code).To(Equal(0), errOut)
		read, _ := decode(out)["bearer"].(string)
		Expect(read).NotTo(BeEmpty(), out)

		code, out, errOut = thresh(ctx, read, "build", "submit", "--pipeline-slug", "hello", "--pipeline-yaml", gate)
		Expect(code).To(Equal(1))
		Expect(out).To(BeEmpty())
		f := decode(errOut)
		Expect(f).To(HaveKeyWithValue("reason", "permission_denied"))
		Expect(f).To(HaveKeyWithValue("next_step", Not(BeEmpty())))
		Expect(f).To(HaveKey("request_id"))
		Expect(errOut).NotTo(ContainSubstring(read), "the token is never echoed")
	}, SpecTimeout(2*time.Minute))

	It("reports thresh's own version and commit", func(ctx SpecContext) {
		code, out, errOut := thresh(ctx, "", "version")
		Expect(code).To(Equal(0), errOut)
		Expect(out).To(MatchRegexp(`^v0\.0\.0\+(\d{8}T\d{6}Z\.)?g[0-9a-f]{12}(\.dirty)?\n$`), "a development build names its commit")
	}, SpecTimeout(time.Minute))

	It("refuses builds list without THRESH_TOKEN, naming it", func(ctx SpecContext) {
		code, _, errOut := thresh(ctx, "", "builds", "list", "--pipeline-slug", "hello")
		Expect(code).To(Equal(1))
		f := decode(errOut)
		Expect(f).To(HaveKeyWithValue("reason", "unauthenticated"))
		Expect(f["next_step"]).To(ContainSubstring("THRESH_TOKEN"))
	}, SpecTimeout(2*time.Minute))

	It("serves the same use cases as MCP tools over stdio, with single-line bounded results", Label(testsupport.Req(32)), func(ctx SpecContext) {
		cmd := exec.Command(bin, "mcp", "serve", "--stdio")
		cmd.Env = append(os.Environ(), "THRESH_ENDPOINT="+gateway, "THRESH_TOKEN="+submitTok)
		cmd.Stderr = GinkgoWriter
		c := mcp.NewClient(&mcp.Implementation{Name: "cmd/thresh integration_test.go", Version: "v0"}, nil)
		s, err := c.Connect(ctx, &mcp.CommandTransport{Command: cmd}, nil)
		Expect(err).NotTo(HaveOccurred())
		defer func() { _ = s.Close() }()

		annotations := map[string]*mcp.ToolAnnotations{}
		for t, err := range s.Tools(ctx, nil) {
			Expect(err).NotTo(HaveOccurred())
			annotations[t.Name] = t.Annotations
		}
		Expect(annotations).To(HaveKey("submit_build"))
		Expect(annotations).To(HaveKey("get_build"))
		Expect(annotations["terminate_environment"]).NotTo(BeNil())
		Expect(annotations["terminate_environment"].DestructiveHint).To(HaveValue(BeTrue()))

		call := func(name string, args map[string]any) map[string]any {
			GinkgoHelper()
			res, err := s.CallTool(ctx, &mcp.CallToolParams{Name: name, Arguments: args})
			Expect(err).NotTo(HaveOccurred())
			Expect(res.Content).To(HaveLen(1))
			text, ok := res.Content[0].(*mcp.TextContent)
			Expect(ok).To(BeTrue())
			Expect(res.IsError).To(BeFalse(), text.Text)
			Expect(text.Text).NotTo(ContainSubstring("\n"), "one line of JSON")
			Expect(len(text.Text)).To(BeNumerically("<=", maxResultBytes))
			return decode(text.Text)
		}

		viaMCP := call("submit_build", map[string]any{"pipeline_slug": "hello", "message": "via MCP", "pipeline_yaml": gate})
		mcpID, _ := field(viaMCP, "build", "build_id").(string)
		Expect(mcpID).NotTo(BeEmpty())
		code, out, errOut := thresh(ctx, submitTok, "build", "submit", "--pipeline-slug", "hello", "--message", "via the CLI", "--pipeline-yaml", gate, "-o", "json")
		Expect(code).To(Equal(0), errOut)
		cliID, _ := field(decode(out), "build", "build_id").(string)

		By("reading each build through the other surface")
		got := call("get_build", map[string]any{"build_id": cliID})
		Expect(field(got, "build", "message")).To(Equal("via the CLI"))
		code, out, errOut = thresh(ctx, submitTok, "build", "get", "--build-id", mcpID, "-o", "json")
		Expect(code).To(Equal(0), errOut)
		Expect(field(decode(out), "build", "message")).To(Equal("via MCP"))
		Expect(field(decode(out), "build", "pipeline_slug")).To(Equal(field(got, "build", "pipeline_slug")))
	}, SpecTimeout(2*time.Minute))
})
