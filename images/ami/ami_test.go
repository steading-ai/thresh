package ami_test

import (
	"bufio"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.yaml.in/yaml/v3"

	"github.com/steading-ai/thresh/internal/testsupport"
)

// versions reads a VERSIONS file as key=value lines, with quotes removed.
func versions(path string) map[string]string {
	GinkgoHelper()
	f, err := os.Open(path)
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

var _ = Describe("the environment image's pins", Label(testsupport.Unit, testsupport.Req(3)), func() {
	It("records the Ubuntu release and serial it builds on, the architectures, and the date checked", func() {
		v := versions("VERSIONS")
		Expect(v["UBUNTU_RELEASE"]).To(Equal("26.04"))
		Expect(v["UBUNTU_CODENAME"]).To(Equal("resolute"))
		Expect(v["UBUNTU_SERIAL"]).To(MatchRegexp(`^\d{8}(\.\d+)?$`))
		Expect(strings.Fields(v["ARCHES"])).To(ConsistOf("arm64", "x86_64"))
		Expect(v["CHECKED"]).To(MatchRegexp(`^\d{4}-\d{2}-\d{2}$`))
	})

	It("installs, checks and validates the pinned AWS CLI in the component", func() {
		v := versions("VERSIONS")
		b, err := os.ReadFile("component.yaml")
		Expect(err).NotTo(HaveOccurred())
		c := string(b)
		version := v["AWSCLI_VERSION"]
		for arch, machine := range map[string]string{"ARM64": "aarch64", "AMD64": "x86_64"} {
			Expect(v["AWSCLI_SHA256_"+arch]).To(MatchRegexp(`^[0-9a-f]{64}$`))
			Expect(c).To(ContainSubstring(machine + ") zip=awscli-exe-linux-" + machine + "-" + version + ".zip sum=" + v["AWSCLI_SHA256_"+arch] + " ;;"))
		}
		Expect(c).To(ContainSubstring(`grep -F "aws-cli/` + version + ` "`))
		Expect(strings.Count(c, version)).To(Equal(3), "each zip and the validate step name the version once")
	})

	It("pins the agent as images/agent/VERSIONS does", func() {
		ami, agent := versions("VERSIONS"), versions("../agent/VERSIONS")
		Expect(ami["AGENT_VERSION"]).To(Equal(agent["AGENT_VERSION"]))
		for _, arch := range []string{"AMD64", "ARM64"} {
			Expect(ami["AGENT_SHA256_"+arch]).To(MatchRegexp(`^[0-9a-f]{64}$`))
			Expect(ami["AGENT_SHA256_"+arch]).To(Equal(agent["AGENT_SHA256_"+arch]), arch)
		}
	})

	It("installs, checks and validates that agent in the component", func() {
		v := versions("VERSIONS")
		b, err := os.ReadFile("component.yaml")
		Expect(err).NotTo(HaveOccurred())
		c := string(b)
		version := v["AGENT_VERSION"]
		Expect(c).To(ContainSubstring("https://github.com/buildkite/agent/releases/download/v" + version + "/$tarball"))
		for _, arch := range []string{"arm64", "amd64"} {
			Expect(c).To(ContainSubstring("tarball=buildkite-agent-linux-" + arch + "-" + version + ".tar.gz sum=" + v["AGENT_SHA256_"+strings.ToUpper(arch)] + " ;;"))
		}
		Expect(c).To(ContainSubstring(`grep -F "buildkite-agent version ` + version + `"`))
		// Each tarball names the version once, the URL once and the validate
		// step once, so a fifth names some other agent.
		Expect(strings.Count(c, version)).To(Equal(4))
		Expect(strings.Count(c, "releases/download/")).To(Equal(1))
	})
})

// commands returns the commands of each of the component's ExecuteBash
// steps, by step name.
func commands() map[string][]string {
	GinkgoHelper()
	b, err := os.ReadFile("component.yaml")
	Expect(err).NotTo(HaveOccurred())
	var doc struct {
		Phases []struct {
			Steps []struct {
				Name   string
				Action string
				Inputs yaml.Node
			}
		}
	}
	Expect(yaml.Unmarshal(b, &doc)).To(Succeed())
	out := map[string][]string{}
	for _, p := range doc.Phases {
		for _, s := range p.Steps {
			if s.Action == "ExecuteBash" {
				var in struct{ Commands []string }
				Expect(s.Inputs.Decode(&in)).To(Succeed())
				for _, c := range in.Commands {
					// A block scalar keeps its final newline.
					out[s.Name] = append(out[s.Name], strings.TrimSuffix(c, "\n"))
				}
			}
		}
	}
	return out
}

// installAgent runs the component's InstallAgent step, which holds no
// templatefile interpolation, so it runs as written, on a machine whose uname -m is machine, with
// fakes for the commands that reach outside it. It returns the step's exit
// status and what the fakes recorded: curl's URL and the line sha256sum
// checked.
func installAgent(machine string) (status int, url, checked string) {
	GinkgoHelper()
	install := commands()["InstallAgent"]
	Expect(install).NotTo(BeEmpty())
	script := strings.Join(install, "\n")
	Expect(script).NotTo(ContainSubstring("${"), "the step would need rendering")

	dir := GinkgoT().TempDir()
	bin, log := filepath.Join(dir, "bin"), filepath.Join(dir, "log")
	Expect(os.MkdirAll(bin, 0o755)).To(Succeed())
	fakes := map[string]string{
		"uname":     `echo "` + machine + `"`,
		"curl":      `printf '%s' "${@: -1}" >"` + log + `.url"; : >agent.tar.gz`,
		"sha256sum": `[[ $1 == -c && $2 == - ]] || exit 1; cat >"` + log + `.sum"`,
		"tar":       `: >buildkite-agent`,
		"install":   `:`,
	}
	for name, body := range fakes {
		Expect(os.WriteFile(filepath.Join(bin, name), []byte("#!/bin/bash\n"+body+"\n"), 0o755)).To(Succeed())
	}
	cmd := exec.Command("bash", "-c", script)
	cmd.Env = []string{"PATH=" + bin + ":/usr/bin:/bin", "TMPDIR=" + dir}
	cmd.Stderr = GinkgoWriter
	if err := cmd.Run(); err != nil {
		var exit *exec.ExitError
		Expect(errors.As(err, &exit)).To(BeTrue(), err.Error())
		status = exit.ExitCode()
	}
	u, _ := os.ReadFile(log + ".url")
	sum, _ := os.ReadFile(log + ".sum")
	return status, string(u), strings.TrimSpace(string(sum))
}

var _ = Describe("the environment image's rootless podman", Label(testsupport.Unit, testsupport.Req(3)), func() {
	It("installs podman and gives buildkite subordinate IDs clear of every system ID", func() {
		steps := commands()
		Expect(steps["InstallPackages"]).To(ContainElements(
			"apt-get -o DPkg::Lock::Timeout=300 install -y --no-install-recommends git podman passt catatonit aardvark-dns uidmap dbus-user-session unzip jq skopeo erofs-utils libatomic1",
			"echo 'kernel.apparmor_restrict_unprivileged_userns = 0' >/etc/sysctl.d/20-apparmor.conf",
			"sysctl -w kernel.apparmor_restrict_unprivileged_userns=0",
		), "podman with the recommends rootless podman needs, and the user namespaces Ubuntu's AppArmor would otherwise deny it, now and at every boot")
		Expect(steps["CreateUser"]).To(ContainElements(
			"useradd --system --create-home --home-dir /home/buildkite --uid 10001 buildkite",
			"usermod --add-subuids 100000-165535 --add-subgids 100000-165535 buildkite",
			"loginctl enable-linger buildkite",
		), "65,536 IDs from 100000, above the user's own 10001, so a container's other users map to no user of the host")
	})

	It("runs the agent with the runtime directory the user's linger keeps, once its user manager has started", func() {
		boot, err := os.ReadFile("boot.sh")
		Expect(err).NotTo(HaveOccurred())
		Expect(string(boot)).To(ContainSubstring("\nruntime_dir=/run/user/10001\n"))
		unit, err := os.ReadFile("thresh-agent.service")
		Expect(err).NotTo(HaveOccurred())
		Expect(string(unit)).To(MatchRegexp(`(?m)^Wants=.*\buser@10001\.service\b`))
		Expect(string(unit)).To(MatchRegexp(`(?m)^After=.*\buser@10001\.service\b`))
	})

	It("validates podman as buildkite, running a local image, and leaves no containers storage in the image", func() {
		validate := commands()["RootlessPodman"]
		Expect(validate).To(ContainElement(HavePrefix("as_buildkite() { runuser -u buildkite -- env -i ")))
		Expect(validate).To(ContainElement("cd /"), "buildkite can't work in a directory only root reaches")
		var podman []string
		for _, c := range validate {
			if strings.Contains(c, "podman ") && !strings.HasPrefix(c, "as_buildkite() ") {
				podman = append(podman, c)
			}
		}
		Expect(podman).NotTo(BeEmpty())
		for _, c := range podman {
			Expect(c).To(MatchRegexp(`(^|\| )as_buildkite podman `), "every podman command runs as buildkite")
		}
		Expect(validate).To(ContainElements(
			`grep -q '"rootless": true' /tmp/podman-info.json`,
			`grep -q '"graphDriverName": "overlay"' /tmp/podman-info.json`,
		))
		Expect(validate).To(ContainElement("as_buildkite podman run --rm localhost/thresh-validate /usr/bin/true"))
		Expect(validate[len(validate)-1]).To(Equal("as_buildkite podman system reset --force"))
	})

	It("validates podman 5, whose podman build gives a RUN step the caller's hard open-file limit", func() {
		validate := commands()["RootlessPodman"]
		Expect(validate).To(ContainElements(
			`as_buildkite podman --version | grep -E '^podman version 5\.'`,
			`printf 'FROM localhost/thresh-validate\nRUN echo nofile=$(ulimit -n)\n' >"$ctx/Containerfile"`,
			`hard=$(as_buildkite bash -c 'ulimit -Hn')`,
			`as_buildkite podman build --no-cache --network none "$ctx" 2>&1 | grep -Fx "nofile=$hard"`,
		))
	})

	It("holds no {{, which Image Builder would read as a parameter of its own", func() {
		// https://docs.aws.amazon.com/imagebuilder/latest/userguide/toe-user-defined-variables.html
		b, err := os.ReadFile("component.yaml")
		Expect(err).NotTo(HaveOccurred())
		Expect(string(b)).NotTo(ContainSubstring("{{"))
	})

	It("lets the job become root on its own instance, as a hosted runner's job may", func() {
		Expect(commands()["CreateUser"]).To(ContainElements(
			"echo 'buildkite ALL=(ALL) NOPASSWD:ALL' >/etc/sudoers.d/buildkite",
			"chmod 0440 /etc/sudoers.d/buildkite",
			"visudo -cf /etc/sudoers.d/buildkite",
		))
		Expect(commands()["RootlessPodman"]).To(ContainElement("as_buildkite sudo -n true"))
	})
})

var _ = Describe("the environment image's job limits", Label(testsupport.Unit, testsupport.Req(3)), func() {
	It("runs the agent, and so every step of its job, with 1048576 open files, soft and hard", func() {
		unit, err := os.ReadFile("thresh-agent.service")
		Expect(err).NotTo(HaveOccurred())
		Expect(string(unit)).To(MatchRegexp(`(?m)^LimitNOFILE=1048576$`))
		Expect(commands()["JobLimits"]).To(ContainElements(
			`test "$(systemctl show thresh-agent.service -p LimitNOFILE --value)" = 1048576`,
			`test "$(systemctl show thresh-agent.service -p LimitNOFILESoft --value)" = 1048576`,
			`test "$(runuser -u buildkite -- env -i bash -c 'ulimit -Sn; ulimit -Hn' | tr '\n' ' ')" = '1048576 1048576 '`,
		))
		Expect(commands()["CreateUser"]).To(ContainElement(
			`printf 'buildkite soft nofile 1048576\nbuildkite hard nofile 1048576\n' >/etc/security/limits.d/90-buildkite.conf`,
		), "runuser's pam_limits would otherwise set the soft limit to PID 1's")
	})

	It("gives the job's user inotify room for watchers and many containers, at every boot", func() {
		Expect(commands()["InstallPackages"]).To(ContainElements(
			`printf 'fs.inotify.max_user_instances = 8192\nfs.inotify.max_user_watches = 1048576\n' >/etc/sysctl.d/30-inotify.conf`,
			"sysctl -p /etc/sysctl.d/30-inotify.conf",
		))
		Expect(commands()["JobLimits"]).To(ContainElements(
			`test "$(sysctl -n fs.inotify.max_user_instances)" = 8192`,
			`test "$(sysctl -n fs.inotify.max_user_watches)" = 1048576`,
		))
	})
})

var _ = Describe("the environment image's component, on each architecture", Label(testsupport.Unit, testsupport.Req(3)), func() {
	DescribeTable("installs that architecture's agent, checked against its sum, and no other",
		func(machine, arch, other string) {
			v := versions("VERSIONS")
			status, url, checked := installAgent(machine)
			Expect(status).To(Equal(0))
			Expect(url).To(Equal("https://github.com/buildkite/agent/releases/download/v" + v["AGENT_VERSION"] + "/buildkite-agent-linux-" + arch + "-" + v["AGENT_VERSION"] + ".tar.gz"))
			Expect(checked).To(Equal(v["AGENT_SHA256_"+strings.ToUpper(arch)] + "  agent.tar.gz"))
			Expect(url + checked).NotTo(ContainSubstring(other))
			Expect(checked).NotTo(ContainSubstring(v["AGENT_SHA256_"+strings.ToUpper(other)]))
		},
		Entry("arm64, as Ubuntu's arm64 kernel names it", "aarch64", "arm64", "amd64"),
		Entry("amd64, on Ubuntu's amd64 image", "x86_64", "amd64", "arm64"),
	)

	It("fails on an architecture no agent is pinned for, and downloads nothing", func() {
		status, url, _ := installAgent("riscv64")
		Expect(status).NotTo(Equal(0))
		Expect(url).To(BeEmpty())
	})
})

// token is the acquisition token the fake SSM parameter holds.
const token = "bkjat_fake.acquisition.token"

// boot runs boot.sh with fakes for the commands it calls, each of which
// records its arguments and environment in dir/log, and with userData as
// the instance's user data, or none when it is "". It returns the exit
// status and the script's standard error.
func boot(dir, userData string, agentStatus int) (int, string) {
	GinkgoHelper()
	bin, log := filepath.Join(dir, "bin"), filepath.Join(dir, "log")
	Expect(os.MkdirAll(bin, 0o755)).To(Succeed())
	Expect(os.MkdirAll(log, 0o755)).To(Succeed())
	if userData != "" {
		Expect(os.WriteFile(filepath.Join(dir, "user-data"), []byte(userData), 0o600)).To(Succeed())
	}
	// The instance's tags, unless the spec wrote its own.
	if _, err := os.Stat(filepath.Join(dir, "tags")); os.IsNotExist(err) {
		Expect(os.MkdirAll(filepath.Join(dir, "tags"), 0o755)).To(Succeed())
		for k, v := range instanceTags {
			Expect(os.WriteFile(filepath.Join(dir, "tags", k), []byte(v), 0o600)).To(Succeed())
		}
	}
	// Every fake writes its arguments and environment, NUL-separated, so
	// the spec can look for the token in each.
	record := `printf '%s\0' "$@" >>"` + log + `/$(basename "$0").argv"; /usr/bin/env -0 >>"` + log + `/$(basename "$0").env" 2>/dev/null || /usr/bin/env >>"` + log + `/$(basename "$0").env"` + "\n"
	fakes := map[string]string{
		"curl": record + `url=${@: -1}
case $url in
  */latest/api/token) echo session ;;
  */latest/user-data) cat "` + dir + `/user-data" 2>/dev/null || exit 22 ;;
  */latest/meta-data/placement/region) echo us-east-1 ;;
  */latest/meta-data/tags/instance/*) cat "` + dir + `/tags/${url##*/}" 2>/dev/null || exit 22 ;;
  *) exit 22 ;;
esac
`,
		// aws prints the token, or dir/aws-out, or fails where dir/aws-fail
		// exists, or for as many calls as dir/aws-refuse says.
		"aws": record + `[[ -e "` + dir + `/aws-fail" ]] && exit 255
if [[ -s "` + dir + `/aws-refuse" ]]; then n=$(<"` + dir + `/aws-refuse"); if ((n > 0)); then echo $((n - 1)) >"` + dir + `/aws-refuse"; exit 254; fi; fi
cat "` + dir + `/aws-out" 2>/dev/null || echo '` + token + `'
`,
		"systemctl": record,
		"sleep":     record,
		// runuser runs what follows --, as the real one does as the user.
		"runuser": record + `while [[ $1 != -- ]]; do shift; done; shift; exec "$@"` + "\n",
		// env -i runs the command from the fakes, with only the variables
		// it was given.
		"env": record + `args=("$@"); i=0; [[ ${args[0]} == -i ]] && i=1
vars=(); while [[ ${args[$i]} == *=* ]]; do vars+=("${args[$i]}"); i=$((i+1)); done
exec /usr/bin/env -i "${vars[@]}" "` + bin + `/${args[$i]}" "${args[@]:$((i+1))}"
`,
		"buildkite-agent": record + `cat <&3 >"` + log + `/fd3"; exit ` + strconv.Itoa(agentStatus) + "\n",
	}
	for name, body := range fakes {
		Expect(os.WriteFile(filepath.Join(bin, name), []byte("#!/bin/bash\n"+body), 0o755)).To(Succeed())
	}
	cmd := exec.Command("bash", "boot.sh")
	cmd.Env = []string{"PATH=" + bin + ":/usr/bin:/bin"}
	var stderr strings.Builder
	cmd.Stderr = &stderr
	err := cmd.Run()
	if err != nil {
		var exit *exec.ExitError
		Expect(err).To(BeAssignableToTypeOf(exit))
		return err.(*exec.ExitError).ExitCode(), stderr.String()
	}
	return 0, stderr.String()
}

// recorded reads what the fake name recorded, as a list of NUL-separated
// fields, or nil when it never ran.
func recorded(dir, name, kind string) []string {
	GinkgoHelper()
	b, err := os.ReadFile(filepath.Join(dir, "log", name+"."+kind))
	if os.IsNotExist(err) {
		return nil
	}
	Expect(err).NotTo(HaveOccurred())
	return strings.FieldsFunc(string(b), func(r rune) bool { return r == 0 || r == '\n' })
}

const userData = "THRESH_ENDPOINT=https://ci.example.com\n"

// instanceTags are the tags the fleet puts on an environment's instance.
var instanceTags = map[string]string{
	"thresh:job-id": "job-1", "thresh:env-id": "env-1", "thresh:queue": "default",
	"thresh:bootstrap-credential": "/thresh/acquisition/env-1",
}

var _ = Describe("the environment image's boot script", Label(testsupport.Unit, testsupport.Req(3), testsupport.Op("agent.register")), func() {
	var dir string

	BeforeEach(func() {
		testsupport.ForbidNetwork()
		dir = GinkgoT().TempDir()
	})

	It("starts the agent with ADR 0002's flags and the token on fd 3, then powers off", func() {
		status, stderr := boot(dir, userData, 0)
		Expect(status).To(Equal(0), stderr)
		Expect(recorded(dir, "buildkite-agent", "argv")).To(Equal([]string{
			"start",
			"--acquire-job", "job-1",
			"--ping-mode", "poll-only",
			"--endpoint", "https://ci.example.com/v3",
			"--token", "fd://3",
			"--name", "thresh-env-1",
			"--spawn", "1",
			"--hooks-path", "/etc/buildkite-agent/hooks",
			"--queue", "default",
		}))
		fd3, err := os.ReadFile(filepath.Join(dir, "log", "fd3"))
		Expect(err).NotTo(HaveOccurred())
		Expect(string(fd3)).To(Equal(token + "\n"))
		Expect(recorded(dir, "runuser", "argv")).To(HaveExactElements("-u", "buildkite", "--", "env", "-i",
			"HOME=/home/buildkite", "PATH=/usr/local/bin:/usr/bin:/bin", "BUILDKITE_BUILD_PATH=/home/buildkite/builds", "XDG_RUNTIME_DIR=/run/user/10001",
			"buildkite-agent", "start", "--acquire-job", "job-1", "--ping-mode", "poll-only", "--endpoint", "https://ci.example.com/v3",
			"--token", "fd://3", "--name", "thresh-env-1", "--spawn", "1", "--hooks-path", "/etc/buildkite-agent/hooks", "--queue", "default"))
		Expect(recorded(dir, "aws", "argv")).To(Equal([]string{
			"ssm", "get-parameter", "--region", "us-east-1",
			"--name", "/thresh/acquisition/env-1", "--with-decryption", "--query", "Parameter.Value", "--output", "text",
		}))
		Expect(recorded(dir, "systemctl", "argv")).To(Equal([]string{"poweroff"}))
	})

	It("leaves the token in no command line and no environment", func() {
		status, stderr := boot(dir, userData, 0)
		Expect(status).To(Equal(0), stderr)
		for _, fake := range []string{"curl", "aws", "runuser", "env", "buildkite-agent", "systemctl"} {
			for _, kind := range []string{"argv", "env"} {
				for _, field := range recorded(dir, fake, kind) {
					Expect(field).NotTo(ContainSubstring(token), "%s's %s", fake, kind)
				}
			}
		}
		Expect(stderr).NotTo(ContainSubstring(token))
		// bash, which the fake agent runs in, adds PWD, SHLVL and _ itself.
		var agentEnv []string
		for _, kv := range recorded(dir, "buildkite-agent", "env") {
			if k, _, _ := strings.Cut(kv, "="); k != "PWD" && k != "SHLVL" && k != "_" {
				agentEnv = append(agentEnv, kv)
			}
		}
		Expect(agentEnv).To(ConsistOf(
			"HOME=/home/buildkite", "PATH=/usr/local/bin:/usr/bin:/bin", "BUILDKITE_BUILD_PATH=/home/buildkite/builds", "XDG_RUNTIME_DIR=/run/user/10001",
		), "the agent's environment holds only what the script gives it")
	})

	It("drops a trailing slash from the endpoint", func() {
		status, stderr := boot(dir, strings.Replace(userData, "https://ci.example.com\n", "https://ci.example.com/\n", 1), 0)
		Expect(status).To(Equal(0), stderr)
		Expect(recorded(dir, "buildkite-agent", "argv")).To(ContainElement("https://ci.example.com/v3"))
	})

	It("never traces its commands, which would print the token", func() {
		b, err := os.ReadFile("boot.sh")
		Expect(err).NotTo(HaveOccurred())
		Expect(string(b)).NotTo(MatchRegexp(`set\s+[-+]\w*x|xtrace|BASH_XTRACEFD|^#!.*\s-\w*x`))
	})

	It("exits with the agent's status and powers off when the agent fails", func() {
		status, stderr := boot(dir, userData, 3)
		Expect(status).To(Equal(3), stderr)
		Expect(stderr).To(ContainSubstring("the agent exited 3"))
		Expect(recorded(dir, "systemctl", "argv")).To(Equal([]string{"poweroff"}))
	})

	DescribeTable("refuses user data it can't run, starts no agent, and powers off",
		func(data, message string) {
			status, stderr := boot(dir, data, 0)
			Expect(status).To(Equal(64))
			Expect(stderr).To(ContainSubstring(message))
			Expect(recorded(dir, "buildkite-agent", "argv")).To(BeNil())
			Expect(recorded(dir, "aws", "argv")).To(BeNil())
			Expect(recorded(dir, "systemctl", "argv")).To(Equal([]string{"poweroff"}))
		},
		Entry("none", "", "the instance has no user data"),
		Entry("an unknown key", userData+"BUILDKITE_AGENT_TOKEN=x\n", "unknown key: BUILDKITE_AGENT_TOKEN"),
		Entry("a job's key, which tags carry", userData+"THRESH_JOB_ID=job-2\n", "unknown key: THRESH_JOB_ID"),
		Entry("no endpoint", "# nothing\n", "doesn't set THRESH_ENDPOINT"),
	)

	DescribeTable("refuses an instance missing one of its job's tags, starts no agent, and powers off",
		func(missing string) {
			Expect(os.MkdirAll(filepath.Join(dir, "tags"), 0o755)).To(Succeed())
			for k, v := range instanceTags {
				if k != missing {
					Expect(os.WriteFile(filepath.Join(dir, "tags", k), []byte(v), 0o600)).To(Succeed())
				}
			}
			status, stderr := boot(dir, userData, 0)
			Expect(status).To(Equal(64))
			Expect(stderr).To(ContainSubstring("the instance has no tag " + missing))
			Expect(recorded(dir, "aws", "argv")).To(BeNil())
			Expect(recorded(dir, "buildkite-agent", "argv")).To(BeNil())
			Expect(recorded(dir, "systemctl", "argv")).To(Equal([]string{"poweroff"}))
		},
		Entry(nil, "thresh:job-id"),
		Entry(nil, "thresh:env-id"),
		Entry(nil, "thresh:queue"),
		Entry(nil, "thresh:bootstrap-credential"),
	)

	It("waits for the parameter to be tagged for the instance, then starts the agent", func() {
		Expect(os.WriteFile(filepath.Join(dir, "aws-refuse"), []byte("3"), 0o600)).To(Succeed())
		status, stderr := boot(dir, userData, 0)
		Expect(status).To(Equal(0), stderr)
		Expect(recorded(dir, "sleep", "argv")).To(Equal([]string{"5", "5", "5"}))
		fd3, err := os.ReadFile(filepath.Join(dir, "log", "fd3"))
		Expect(err).NotTo(HaveOccurred())
		Expect(string(fd3)).To(Equal(token + "\n"))
	})

	DescribeTable("starts no agent and powers off when it can't read the token",
		func(file, content, message string) {
			Expect(os.WriteFile(filepath.Join(dir, file), []byte(content), 0o600)).To(Succeed())
			status, stderr := boot(dir, userData, 0)
			Expect(status).To(Equal(65))
			Expect(stderr).To(ContainSubstring(message))
			Expect(recorded(dir, "buildkite-agent", "argv")).To(BeNil())
			Expect(recorded(dir, "systemctl", "argv")).To(Equal([]string{"poweroff"}))
		},
		Entry("the parameter can't be read", "aws-fail", "", "can't read parameter /thresh/acquisition/env-1"),
		Entry("the parameter is empty", "aws-out", "\n", "holds no value"),
		Entry("the parameter has no value", "aws-out", "None\n", "holds no value"),
	)
})

var _ = Describe("the environment image's agent hooks", Label(testsupport.Unit, testsupport.Req(3), testsupport.Req(24)), func() {
	It("installs images/hooks/environment where boot.sh points the agent", func() {
		b, err := os.ReadFile("component.yaml")
		Expect(err).NotTo(HaveOccurred())
		Expect(string(b)).To(ContainSubstring("          - path: /etc/buildkite-agent/hooks/environment\n            permissions: 0755\n            owner: root\n            group: root\n            content: |\n              ${indent(14, environment_hook)}\n"))
		boot, err := os.ReadFile("boot.sh")
		Expect(err).NotTo(HaveOccurred())
		Expect(string(boot)).To(ContainSubstring("--hooks-path /etc/buildkite-agent/hooks "))
		hook, err := os.ReadFile("../hooks/environment")
		Expect(err).NotTo(HaveOccurred())
		Expect(string(hook)).NotTo(Or(ContainSubstring("${"), ContainSubstring("%{")), "templatefile would interpolate it")
	})
})

var _ = Describe("the environment image's component, as templatefile renders it", Label(testsupport.Unit, testsupport.Req(3)), func() {
	// indent is Terraform's indent function
	// (https://opentofu.org/docs/language/functions/indent/).
	indent := func(n int, s string) string {
		return strings.ReplaceAll(s, "\n", "\n"+strings.Repeat(" ", n))
	}
	read := func(name string) string {
		GinkgoHelper()
		b, err := os.ReadFile(name)
		Expect(err).NotTo(HaveOccurred())
		return string(b)
	}

	It("renders with every template variable filled", func() {
		rendered := strings.NewReplacer(
			"${indent(14, boot_script)}", indent(14, read("boot.sh")),
			"${indent(14, service_unit)}", indent(14, read("thresh-agent.service")),
			"${indent(14, environment_hook)}", indent(14, read("../hooks/environment")),
		).Replace(read("component.yaml"))
		Expect(rendered).NotTo(ContainSubstring("indent(14,"), "every template variable is filled")
	})
})

var _ = Describe("the environment image's systemd unit", Label(testsupport.Unit, testsupport.Req(3)), func() {
	It("powers the instance off however the service ends", func() {
		b, err := os.ReadFile("thresh-agent.service")
		Expect(err).NotTo(HaveOccurred())
		unit := string(b)
		Expect(unit).To(MatchRegexp(`(?m)^\[Unit\]\n(?:[^\[].*\n)*SuccessAction=poweroff\n`))
		Expect(unit).To(MatchRegexp(`(?m)^\[Unit\]\n(?:[^\[].*\n)*FailureAction=poweroff\n`))
		Expect(unit).To(ContainSubstring("ExecStart=/opt/thresh/boot.sh\n"))
	})
})
