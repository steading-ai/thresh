package emulators_test

import (
	"context"
	"net/http"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// The Lambda Runtime Interface Emulator serves one invocation at a time.
// A second invocation while one is in flight makes it panic and exit,
// failing both (aws/aws-lambda-runtime-interface-emulator#97). So each
// function runs as several Compose replicas (defs.Functions), and a shim
// sends a replica at most one invocation at a time
// (docs/adr/0007-local-emulation.md).
var _ = Describe("the Lambda Runtime Interface Emulator", Label(testsupport.Integration, testsupport.Req(34)), func() {
	var invokeURL, container string

	BeforeEach(func(ctx SpecContext) {
		bootstrap := filepath.Join(GinkgoT().TempDir(), "bootstrap")
		build := exec.CommandContext(ctx, "go", "build", "-o", bootstrap, "./testdata/sleeper")
		build.Env = append(build.Environ(), "CGO_ENABLED=0", "GOOS=linux", "GOARCH="+runtime.GOARCH)
		out, err := build.CombinedOutput()
		Expect(err).NotTo(HaveOccurred(), string(out))

		container = docker(ctx, "create", "--label", "thresh.spec=rie", "--publish", "127.0.0.1::8080", devstack.RIEImage, "handler")
		DeferCleanup(func(ctx context.Context) { docker(ctx, "rm", "--force", container) })
		docker(ctx, "cp", bootstrap, container+":/var/runtime/bootstrap")
		docker(ctx, "start", container)
		port := strings.Split(docker(ctx, "port", container, "8080"), "\n")[0]
		invokeURL = "http://" + port + "/2015-03-31/functions/function/invocations"
		Eventually(func() error { _, err := invoke(ctx, invokeURL, 0); return err }).
			WithContext(ctx).WithTimeout(30 * time.Second).Should(Succeed())
	}, NodeTimeout(3*60e9))

	It("serves invocations one after another", func(ctx SpecContext) {
		for range 3 {
			status, err := invoke(ctx, invokeURL, 100)
			Expect(err).NotTo(HaveOccurred())
			Expect(status).To(Equal(http.StatusOK))
		}
	})

	It("dies on a second invocation while one is in flight, failing both", func(ctx SpecContext) {
		var wg sync.WaitGroup
		var firstErr error
		before := invocations(ctx, container)
		wg.Go(func() { _, firstErr = invoke(ctx, invokeURL, 5000) })
		Eventually(func() int { return invocations(ctx, container) }).
			WithContext(ctx).WithTimeout(4*time.Second).WithPolling(50*time.Millisecond).
			Should(BeNumerically(">", before), "the first invocation never reached the runtime")
		_, secondErr := invoke(ctx, invokeURL, 10)
		wg.Wait()

		Expect(firstErr).To(HaveOccurred())
		Expect(secondErr).To(HaveOccurred())
		Eventually(func() string { return docker(ctx, "inspect", "--format", "{{.State.Running}}", container) }).
			WithContext(ctx).WithTimeout(10 * time.Second).Should(Equal("false"))
		logs := exec.CommandContext(ctx, "docker", "logs", container)
		out, _ := logs.CombinedOutput()
		Expect(string(out)).To(ContainSubstring("ReserveFailed: AlreadyReserved"))
		Expect(string(out)).To(ContainSubstring("panic:"))
	})
})

// invocations counts the invocations the sleeper runtime has started.
func invocations(ctx context.Context, container string) int {
	out, _ := exec.CommandContext(ctx, "docker", "logs", container).CombinedOutput()
	return strings.Count(string(out), "sleeper: invoked")
}

// invoke sends one invocation that sleeps for sleepMS and returns the
// status, or the error when the emulator answers nothing.
func invoke(ctx context.Context, url string, sleepMS int) (int, error) {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, strings.NewReader(`{"sleep_ms":`+strconv.Itoa(sleepMS)+`}`))
	if err != nil {
		return 0, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, err
	}
	_ = resp.Body.Close()
	return resp.StatusCode, nil
}

func docker(ctx context.Context, args ...string) string {
	GinkgoHelper()
	out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput()
	Expect(err).NotTo(HaveOccurred(), "docker %s: %s", strings.Join(args, " "), out)
	return strings.TrimSpace(string(out))
}
