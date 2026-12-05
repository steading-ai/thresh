package agent_test

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/testsupport"
)

// versions reads VERSIONS as key=value lines, with quotes removed.
func versions() map[string]string {
	f, err := os.Open("VERSIONS")
	Expect(err).NotTo(HaveOccurred())
	defer func() { _ = f.Close() }()
	out := map[string]string{}
	s := bufio.NewScanner(f)
	for s.Scan() {
		line := strings.TrimSpace(s.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		k, v, ok := strings.Cut(line, "=")
		Expect(ok).To(BeTrue(), line)
		out[k] = strings.Trim(v, `"`)
	}
	Expect(s.Err()).NotTo(HaveOccurred())
	return out
}

var _ = Describe("the agent image's pins", Label(testsupport.Unit, testsupport.Req(3)), func() {
	BeforeEach(testsupport.ForbidNetwork)

	It("records the agent version, two SHA-256 sums and a digest-pinned base", func() {
		v := versions()
		Expect(v).To(HaveKeyWithValue("AGENT_VERSION", "4.15.0"))
		Expect(v["AGENT_SHA256_AMD64"]).To(MatchRegexp(`^[0-9a-f]{64}$`))
		Expect(v["AGENT_SHA256_ARM64"]).To(MatchRegexp(`^[0-9a-f]{64}$`))
		Expect(v["BASE_IMAGE"]).To(MatchRegexp(`@sha256:[0-9a-f]{64}$`))
		Expect(v["CHECKED"]).To(MatchRegexp(`^\d{4}-\d{2}-\d{2}$`))
	})

	It("pins the same values in the Dockerfile", func() {
		v := versions()
		dockerfile, err := os.ReadFile("Dockerfile")
		Expect(err).NotTo(HaveOccurred())
		d := string(dockerfile)
		Expect(d).To(ContainSubstring("\nFROM " + v["BASE_IMAGE"] + "\n"))
		for _, k := range []string{"AGENT_VERSION", "AGENT_SHA256_AMD64", "AGENT_SHA256_ARM64"} {
			Expect(d).To(ContainSubstring("ARG "+k+"="+v[k]+"\n"), k)
		}
	})

	It("never relies on the agent disconnecting after its job", func() {
		flag := "disconnect" + "-after-job"
		for _, name := range []string{"Dockerfile", "entrypoint.sh", "build.sh", "fetch.sh"} {
			data, err := os.ReadFile(name)
			Expect(err).NotTo(HaveOccurred())
			Expect(string(data)).NotTo(ContainSubstring(flag), name)
		}
	})

	It("locks the Alpine packages for both architectures", func() {
		data, err := os.ReadFile("APK.lock")
		Expect(err).NotTo(HaveOccurred())
		arches := map[string]int{}
		for line := range strings.SplitSeq(strings.TrimSpace(string(data)), "\n") {
			fields := strings.Fields(line)
			Expect(fields).To(HaveLen(3), line)
			Expect(fields[1]).To(MatchRegexp(`^[0-9a-f]{64}$`), line)
			Expect(fields[2]).To(HaveSuffix(".apk"), line)
			arches[fields[0]]++
		}
		Expect(arches).To(HaveKey("amd64"))
		Expect(arches).To(HaveKey("arm64"))
	})
})

// image returns the tag mise run image:agent recorded.
func image() string {
	data, err := os.ReadFile("TAG")
	if errors.Is(err, os.ErrNotExist) {
		Fail("images/agent/TAG is missing: run mise run image:agent first")
	}
	Expect(err).NotTo(HaveOccurred())
	return strings.TrimSpace(string(data))
}

type run struct {
	code   int
	output string
}

// docker runs the image with env and returns its exit status and its
// combined output, which is what docker logs would show.
func docker(ctx context.Context, env map[string]string) run {
	args := []string{"run", "--rm", "--add-host", "host.docker.internal:host-gateway"}
	for k, v := range env {
		args = append(args, "-e", k+"="+v)
	}
	args = append(args, image())
	cmd := exec.CommandContext(ctx, "docker", args...)
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	err := cmd.Run()
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		return run{exit.ExitCode(), out.String()}
	}
	Expect(err).NotTo(HaveOccurred(), out.String())
	return run{0, out.String()}
}

const (
	token = "bkjat_sentinel-token-value-0123456789abcdef"
	// heldToken makes the stub hold the registration open.
	heldToken = "bkjat_held-sentinel-token-value-0123456789"
)

var _ = Describe("the agent image", Label(testsupport.Integration, testsupport.Req(3), testsupport.Op("agent.register")), func() {
	var (
		endpoint  string
		registers chan *http.Request
	)

	var hold chan struct{}

	BeforeEach(func() {
		registers = make(chan *http.Request, 8)
		hold = make(chan struct{})
		listener, err := net.Listen("tcp", "0.0.0.0:0")
		Expect(err).NotTo(HaveOccurred())
		server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && r.URL.Path == "/v3/register" {
				registers <- r
				if r.Header.Get("Authorization") == "Token "+heldToken {
					select {
					case <-hold:
					case <-r.Context().Done():
					}
					return
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusUnprocessableEntity)
				_, _ = w.Write([]byte(`{"message":"Job is not eligible for job acquisition registration"}`))
				return
			}
			http.NotFound(w, r)
		}))
		server.Listener = listener
		server.Start()
		DeferCleanup(server.Close)
		// Cleanups run last first, so held registrations are released
		// before the server waits for them.
		DeferCleanup(func() { close(hold) })
		endpoint = "http://host.docker.internal:" + strconv.Itoa(listener.Addr().(*net.TCPAddr).Port)
	})

	env := func() map[string]string {
		return map[string]string{
			"THRESH_JOB_ID":            "0190d1a0-0000-7000-8000-000000000001",
			"THRESH_ENDPOINT":          endpoint,
			"THRESH_ACQUISITION_TOKEN": token,
			"THRESH_ENV_ID":            "env-1",
			"THRESH_QUEUE":             "default",
		}
	}

	It("exits 27 when registration is refused as ineligible, without printing the token", func(ctx SpecContext) {
		r := docker(ctx, env())
		Expect(r.code).To(Equal(27), r.output)
		Expect(r.output).NotTo(ContainSubstring(token))

		var req *http.Request
		Eventually(registers).Should(Receive(&req))
		Expect(req.Header.Get("Authorization")).To(Equal("Token " + token))
	}, SpecTimeout(2*time.Minute))

	DescribeTable("fails fast, naming a missing variable",
		func(ctx SpecContext, missing string) {
			e := env()
			delete(e, missing)
			r := docker(ctx, e)
			Expect(r.code).NotTo(Equal(0))
			Expect(r.output).To(ContainSubstring("thresh-agent: " + missing + " is not set"))
			Expect(r.output).NotTo(ContainSubstring(token))
			Expect(registers).NotTo(Receive())
		},
		Entry(nil, "THRESH_ACQUISITION_TOKEN", SpecTimeout(time.Minute)),
		Entry(nil, "THRESH_JOB_ID", SpecTimeout(time.Minute)),
		Entry(nil, "THRESH_ENDPOINT", SpecTimeout(time.Minute)),
		Entry(nil, "THRESH_ENV_ID", SpecTimeout(time.Minute)),
		Entry(nil, "THRESH_QUEUE", SpecTimeout(time.Minute)),
	)

	It("leaves the token in no process's environment or command line while the agent runs", func(ctx SpecContext) {
		e := env()
		e["THRESH_ACQUISITION_TOKEN"] = heldToken
		args := []string{"run", "-d", "--add-host", "host.docker.internal:host-gateway"}
		for k, v := range e {
			args = append(args, "-e", k+"="+v)
		}
		out, err := exec.CommandContext(ctx, "docker", append(args, image())...).Output()
		Expect(err).NotTo(HaveOccurred())
		id := strings.TrimSpace(string(out))
		DeferCleanup(func() { _ = exec.Command("docker", "rm", "-f", id).Run() })

		// The registration is held open, so the agent is running and has
		// re-executed itself by the time it arrives.
		Eventually(registers).WithTimeout(time.Minute).Should(Receive())
		// docker exec starts this probe with the container's configured
		// environment, which no job process inherits, so the probe skips
		// itself and its children.
		script := `for d in /proc/[0-9]*; do
  p=${d#/proc/}
  [ "$p" = "$$" ] && continue
  [ "$(awk '/^PPid/ {print $2}' "$d/status" 2>/dev/null)" = "$$" ] && continue
  tr '\0' '\n' <"$d/environ" 2>/dev/null
  tr '\0' '\n' <"$d/cmdline" 2>/dev/null
done`
		procs, err := exec.CommandContext(ctx, "docker", "exec", id, "sh", "-c", script).CombinedOutput()
		Expect(err).NotTo(HaveOccurred(), string(procs))
		Expect(string(procs)).To(ContainSubstring("buildkite-agent"))
		Expect(string(procs)).NotTo(ContainSubstring(heldToken))
	}, SpecTimeout(2*time.Minute))

	It("runs the agent as a non-root user", func(ctx SpecContext) {
		cmd := exec.CommandContext(ctx, "docker", "run", "--rm", "--entrypoint", "id", image(), "-u")
		out, err := cmd.Output()
		Expect(err).NotTo(HaveOccurred())
		Expect(strings.TrimSpace(string(out))).NotTo(Equal("0"))
	}, SpecTimeout(time.Minute))

	It("carries thresh-aws-identity, which finds no credentials at once where none are given", Label(testsupport.Req(28)), func(ctx SpecContext) {
		cmd := exec.CommandContext(ctx, "docker", "run", "--rm", "--network", "none", "--entrypoint", "thresh-aws-identity", image())
		var stderr strings.Builder
		cmd.Stderr = &stderr
		err := cmd.Run()
		var exit *exec.ExitError
		Expect(errors.As(err, &exit)).To(BeTrue(), "%v: %s", err, stderr.String())
		Expect(exit.ExitCode()).To(Equal(3), stderr.String())
		Expect(stderr.String()).To(ContainSubstring("no AWS credentials"))
	}, SpecTimeout(30*time.Second))
})
