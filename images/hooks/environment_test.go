package hooks_test

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/testsupport"
)

// token is the GITHUB_TOKEN the fake agent answers with.
const token = "ghs_0nlyTh1sRep0sC0ntents"

// fakeAgent is a buildkite-agent that answers secret get GITHUB_TOKEN with
// token, or fails when no token file exists, and appends its arguments to
// the file argv.
const fakeAgent = `#!/bin/sh
printf '%s\n' "$*" >>"$FAKE_DIR/argv"
if [ "$*" = "secret get GITHUB_TOKEN" ] && [ -f "$FAKE_DIR/token" ]; then
  cat "$FAKE_DIR/token"
  exit 0
fi
echo "fake buildkite-agent: no secret" >&2
exit 1
`

// sourced runs the hook as the agent's POSIX hook wrapper does
// (github.com/buildkite/agent internal/job/hook/wrapper.go): sourced, then
// the environment dumped, and then script, in the same shell, as the
// job's later phases see it. It returns the dumped environment, script's
// output and its stderr.
type sourced struct {
	env, stdout, stderr string
	err                 error
}

var _ = Describe("the environment hook", Label(testsupport.Unit, testsupport.Req(24), testsupport.Op("secrets.get")), func() {
	var dir string

	run := func(repo string, extra []string, script string) sourced {
		GinkgoHelper()
		hook, err := filepath.Abs("environment")
		Expect(err).NotTo(HaveOccurred())
		wrapper := `. "$HOOK"
export BUILDKITE_HOOK_EXIT_STATUS=$?
env >"$FAKE_DIR/after"
` + script
		cmd := exec.Command("bash", "-c", wrapper)
		cmd.Dir = dir
		cmd.Env = append([]string{
			"HOOK=" + hook, "FAKE_DIR=" + dir, "HOME=" + dir,
			"PATH=" + filepath.Join(dir, "bin") + ":" + os.Getenv("PATH"),
			"GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=/dev/null", "GIT_TERMINAL_PROMPT=0", "GIT_ASKPASS=/bin/false",
			"BUILDKITE_REPO=" + repo,
		}, extra...)
		var out, errOut bytes.Buffer
		cmd.Stdout, cmd.Stderr = &out, &errOut
		err = cmd.Run()
		after, rerr := os.ReadFile(filepath.Join(dir, "after"))
		Expect(rerr).NotTo(HaveOccurred(), "the wrapper went on past the hook to dump the environment: %s", errOut.String())
		return sourced{env: string(after), stdout: out.String(), stderr: errOut.String(), err: err}
	}
	// fill asks git for github.com's credentials, tracing what git runs.
	const fill = `printf 'protocol=https\nhost=github.com\npath=ivy/app.git\n\n' | GIT_TRACE=1 git credential fill`

	BeforeEach(func() {
		dir = GinkgoT().TempDir()
		Expect(os.Mkdir(filepath.Join(dir, "bin"), 0o755)).To(Succeed())
		Expect(os.WriteFile(filepath.Join(dir, "bin", "buildkite-agent"), []byte(fakeAgent), 0o755)).To(Succeed())
		Expect(os.WriteFile(filepath.Join(dir, "token"), []byte(token+"\n"), 0o600)).To(Succeed())
	})

	DescribeTable("gives git github.com's token, asked of the agent when git needs it, for a repository on github.com",
		func(repo string) {
			r := run(repo, nil, fill)
			Expect(r.err).NotTo(HaveOccurred(), r.stderr)
			Expect(r.stdout).To(ContainSubstring("username=x-access-token\n"))
			Expect(r.stdout).To(ContainSubstring("password=" + token + "\n"))
			argv, err := os.ReadFile(filepath.Join(dir, "argv"))
			Expect(err).NotTo(HaveOccurred())
			Expect(string(argv)).To(Equal("secret get GITHUB_TOKEN\n"))
			Expect(r.env).NotTo(ContainSubstring(token), "the token is in no environment")
			Expect(r.stderr).NotTo(ContainSubstring(token), "nor in git's trace of what it runs")
		},
		Entry("HTTPS", "https://github.com/ivy/app.git"),
		Entry("scp-like SSH", "git@github.com:ivy/app.git"),
		Entry("SSH, in capitals", "ssh://git@GitHub.com/ivy/app.git"),
	)

	DescribeTable("fetches the repository over HTTPS, however its host is written",
		func(repo, https string) {
			r := run(repo, nil, `git ls-remote --get-url "$BUILDKITE_REPO"`)
			Expect(r.err).NotTo(HaveOccurred(), r.stderr)
			Expect(r.stdout).To(Equal(https + "\n"))
		},
		Entry("scp-like SSH", "git@github.com:ivy/app.git", "https://github.com/ivy/app.git"),
		Entry("scp-like SSH, in capitals", "git@GitHub.com:ivy/app.git", "https://github.com/ivy/app.git"),
		Entry("SSH, in capitals", "ssh://git@GitHub.COM/ivy/app.git", "https://github.com/ivy/app.git"),
		Entry("HTTPS, as it is", "https://github.com/ivy/app.git", "https://github.com/ivy/app.git"),
	)

	It("fetches github.com's SSH URLs over HTTPS, which the token reads", func() {
		r := run("git@github.com:ivy/app.git", nil, `git ls-remote --get-url git@github.com:ivy/app.git; git ls-remote --get-url ssh://git@github.com/ivy/lib.git`)
		Expect(r.err).NotTo(HaveOccurred(), r.stderr)
		Expect(r.stdout).To(Equal("https://github.com/ivy/app.git\nhttps://github.com/ivy/lib.git\n"))
	})

	It("adds to git's environment configuration, keeping what was there", func() {
		r := run("https://github.com/ivy/app.git", []string{"GIT_CONFIG_COUNT=1", "GIT_CONFIG_KEY_0=user.name", "GIT_CONFIG_VALUE_0=job"},
			`git config user.name; git config --get-all credential.https://github.com.helper | wc -l`)
		Expect(r.err).NotTo(HaveOccurred(), r.stderr)
		Expect(strings.Fields(r.stdout)).To(Equal([]string{"job", "2"}))
		Expect(r.env).To(ContainSubstring("GIT_CONFIG_COUNT=6\n"))
	})

	It("offers git no credential when the agent has no token for the job", func() {
		Expect(os.Remove(filepath.Join(dir, "token"))).To(Succeed())
		r := run("https://github.com/ivy/app.git", nil, fill)
		Expect(r.err).To(HaveOccurred(), "with no helper's answer and no terminal, git gives up")
		Expect(r.stdout).NotTo(ContainSubstring("password="))
	})

	DescribeTable("configures nothing for a repository elsewhere",
		func(repo string) {
			r := run(repo, nil, `git config --get-regexp 'credential|url' || true`)
			Expect(r.err).NotTo(HaveOccurred(), r.stderr)
			Expect(r.stdout).To(BeEmpty())
			Expect(r.env).NotTo(ContainSubstring("GIT_CONFIG_COUNT"))
			Expect(filepath.Join(dir, "argv")).NotTo(BeAnExistingFile())
		},
		Entry("another host", "https://gitlab.com/ivy/app.git"),
		Entry("a host that only starts with github.com", "https://github.com.evil.example/ivy/app.git"),
		Entry("none", ""),
	)

	It("leaves the shell that sources it as it was, but for the exports", func() {
		r := run("https://github.com/ivy/app.git", nil, `echo "$-"; shopt -q nocasematch && echo nocasematch; type thresh_github_credentials >/dev/null 2>&1 && echo function; echo "${repo-unset} ${n-unset}"`)
		Expect(r.err).NotTo(HaveOccurred(), r.stderr)
		Expect(r.env).To(ContainSubstring("BUILDKITE_HOOK_EXIT_STATUS=0\n"))
		lines := strings.Split(strings.TrimSpace(r.stdout), "\n")
		Expect(lines).To(HaveLen(2))
		Expect(lines[0]).NotTo(ContainSubstring("e"), "no errexit")
		Expect(lines[1]).To(Equal("unset unset"))
	})
})
