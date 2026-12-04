package gateway_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/infra/defs/routes"
	"github.com/steading-ai/thresh/internal/shim/gateway"
	"github.com/steading-ai/thresh/internal/shim/streams"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

var _ = Describe("The gateway shim with the emulator", Ordered, Label(testsupport.Integration, testsupport.Req(34), testsupport.Op("logs.chunk.upload")), func() {
	var server *httptest.Server

	BeforeAll(func(ctx SpecContext) {
		bootstrap := filepath.Join(GinkgoT().TempDir(), "bootstrap")
		build := exec.CommandContext(ctx, "go", "build", "-o", bootstrap, "./testdata/handler")
		build.Env = append(build.Environ(), "CGO_ENABLED=0", "GOOS=linux", "GOARCH="+runtime.GOARCH)
		out, err := build.CombinedOutput()
		Expect(err).NotTo(HaveOccurred(), string(out))
		c := docker(ctx, "create", "--label", "thresh.spec=shim-gateway", "--publish", "127.0.0.1::8080", devstack.RIEImage, "handler")
		DeferCleanup(func(ctx context.Context) { docker(ctx, "rm", "--force", c) })
		docker(ctx, "cp", bootstrap, c+":/var/runtime/bootstrap")
		docker(ctx, "start", c)
		port := strings.Split(docker(ctx, "port", c, "8080"), "\n")[0]
		pool := streams.NewPool([]string{"http://" + port + "/2015-03-31/functions/function/invocations"})
		server = httptest.NewServer(&gateway.Gateway{Routes: routes.Routes, Functions: map[string]gateway.Invoker{"edge": pool}})
		DeferCleanup(server.Close)
	})

	It("delivers a gzip chunk through the Runtime API to a lambdahttp handler as the bytes sent", func(ctx SpecContext) {
		chunk := gz(bytes.Repeat([]byte("a log line\n"), 1000))
		var resp *http.Response
		// The emulator starts the runtime on the first invocation.
		Eventually(func() int {
			req, _ := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/v3/jobs/J/chunks?sequence=1&offset=0&size=11000", bytes.NewReader(chunk))
			req.Header.Set("Content-Encoding", "gzip")
			var err error
			resp, err = http.DefaultClient.Do(req)
			if err != nil {
				return 0
			}
			if resp.StatusCode != http.StatusAccepted {
				_ = resp.Body.Close()
			}
			return resp.StatusCode
		}).WithContext(ctx).Should(Equal(http.StatusAccepted))
		defer func() { _ = resp.Body.Close() }()
		var got map[string]string
		Expect(json.NewDecoder(resp.Body).Decode(&got)).To(Succeed())
		sum := sha256.Sum256(chunk)
		Expect(got).To(Equal(map[string]string{
			"path":     "/v3/jobs/J/chunks?sequence=1&offset=0&size=11000",
			"encoding": "gzip",
			"sha256":   hex.EncodeToString(sum[:]),
		}))
	})
})

var _ = Describe("The gateway shim in the stack", Label(testsupport.Integration, testsupport.Req(34)), func() {
	It("serves the local custom domain, answering for the api function's route whether or not its profile runs", func(ctx SpecContext) {
		endpoints := stack.Use(ctx)
		Expect(endpoints.Gateway).NotTo(BeEmpty())
		running := docker(ctx, "ps", "--filter", "label=com.docker.compose.project="+endpoints.Project,
			"--filter", "label=com.docker.compose.service=api", "--filter", "status=running", "--quiet")
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, endpoints.Gateway+"/thresh.v1.BuildService/GetBuild", strings.NewReader(`{}`))
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		Expect(err).NotTo(HaveOccurred())
		defer func() { _ = resp.Body.Close() }()
		if running != "" {
			By("the api profile running its function, which refuses a call without a token")
			Expect(resp.StatusCode).To(Equal(http.StatusUnauthorized))
			Expect(io.ReadAll(resp.Body)).To(ContainSubstring(`"code":"unauthenticated"`))
			return
		}
		By("no api function running, which an integration that fails answers on AWS")
		Expect(resp.StatusCode).To(Equal(http.StatusInternalServerError))
		Expect(io.ReadAll(resp.Body)).To(MatchJSON(`{"message":"Internal Server Error"}`))
	})
})

func docker(ctx context.Context, args ...string) string {
	GinkgoHelper()
	out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput()
	Expect(err).NotTo(HaveOccurred(), "docker %s: %s", strings.Join(args, " "), out)
	return strings.TrimSpace(string(out))
}
