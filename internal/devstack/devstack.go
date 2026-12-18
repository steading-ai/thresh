// Package devstack starts and stops the local Compose stack
// (compose.yaml, docs/adr/0007-local-emulation.md) and records where its
// services listen. Each stack is a Compose project with its own name, so
// stacks in different worktrees or test runs never share containers,
// ports or data.
package devstack

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"time"

	"github.com/steading-ai/thresh/internal/adapters/provision"
)

// The credential and region every local service accepts: AWS's documented
// example key pair, which ExtendDB's dev image seeds.
const (
	Region          = "us-east-1"
	AccessKeyID     = "AKIAIOSFODNN7EXAMPLE"
	SecretAccessKey = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
)

// Mode is the overlays a stack runs with. Offline adds compose.offline.yaml,
// which cuts the stack off from the network; Containers adds
// compose.containers.yaml, whose reactor provisions each environment as a
// container running the agent image (internal/exec/local) instead of the
// in-process fake.
type Mode struct {
	Offline, Containers bool
}

// everything is every overlay, for commands that must see every service
// any stack may run.
var everything = Mode{Offline: true, Containers: true}

// Endpoints is where one stack's services listen, as seen from the host.
type Endpoints struct {
	Project string
	Mode
	// AWS service endpoints, as URLs. Scheduler is the scheduler shim.
	DynamoDB, SQS, S3, STS, SSM, KMS, Scheduler string
	// Git is the git daemon's base URL; repositories are below it, such
	// as Git + "/fixture.git".
	Git string
	// Gateway is the gateway shim's base URL, the local custom domain.
	Gateway string
}

// Env returns the endpoints as environment variables. The AWS SDKs read
// AWS_ENDPOINT_URL_<SERVICE> themselves
// (https://docs.aws.amazon.com/sdkref/latest/guide/feature-ss-endpoints.html),
// so code that loads its configuration from the environment reaches the
// stack with no code of its own.
func (e Endpoints) Env() []string {
	flag := func(b bool) string {
		if b {
			return "1"
		}
		return "0"
	}
	return []string{
		"THRESH_PROJECT=" + e.Project,
		"THRESH_OFFLINE=" + flag(e.Offline),
		"THRESH_CONTAINERS=" + flag(e.Containers),
		"AWS_REGION=" + Region,
		"AWS_ACCESS_KEY_ID=" + AccessKeyID,
		"AWS_SECRET_ACCESS_KEY=" + SecretAccessKey,
		"AWS_ENDPOINT_URL_DYNAMODB=" + e.DynamoDB,
		"AWS_ENDPOINT_URL_DYNAMODB_STREAMS=" + e.DynamoDB,
		"AWS_ENDPOINT_URL_SQS=" + e.SQS,
		"AWS_ENDPOINT_URL_S3=" + e.S3,
		"AWS_ENDPOINT_URL_STS=" + e.STS,
		"AWS_ENDPOINT_URL_SSM=" + e.SSM,
		"AWS_ENDPOINT_URL_KMS=" + e.KMS,
		"AWS_ENDPOINT_URL_SCHEDULER=" + e.Scheduler,
		"THRESH_GIT_URL=" + e.Git,
		"THRESH_GATEWAY_URL=" + e.Gateway,
	}
}

// Provision returns the endpoints provisioning needs. The buckets jobs
// reach are in Moto, the STS that issues their sessions
// (defs.Bucket.JobReached).
func (e Endpoints) Provision() provision.Endpoints {
	return provision.Endpoints{DynamoDB: e.DynamoDB, SQS: e.SQS, S3: e.S3, JobS3: e.STS, KMS: e.KMS}
}

// Credentials returns the credential every local service accepts.
func Credentials() provision.Credentials {
	return provision.Credentials{AccessKeyID: AccessKeyID, SecretAccessKey: SecretAccessKey, Region: Region}
}

// ports names each service's container port and the scheme its endpoint
// uses. STS, SSM and KMS share Moto.
var ports = []struct{ service, port, scheme string }{
	{"dynamodb", "18080", "http"},
	{"sqs", "9324", "http"},
	{"s3", "7070", "http"},
	{"moto", "5000", "http"},
	{"git", "9418", "git"},
	{"shim-timers", "9090", "http"},
	{"shim-gateway", "8080", "http"},
}

// projectName is what Compose accepts as a project name.
var projectName = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]*$`)

// NewProject returns a fresh project name.
func NewProject() string {
	b := make([]byte, 4)
	_, _ = rand.Read(b)
	return "thresh-" + hex.EncodeToString(b)
}

// Root finds the repository root, the nearest directory above the working
// directory that holds compose.yaml and go.mod.
func Root() (string, error) {
	dir, err := os.Getwd()
	if err != nil {
		return "", err
	}
	for {
		if exists(filepath.Join(dir, "compose.yaml")) && exists(filepath.Join(dir, "go.mod")) {
			return dir, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", errors.New("devstack: no compose.yaml and go.mod above the working directory")
		}
		dir = parent
	}
}

// Base lists the commands under cmd/ that every stack runs, and Profiles
// those each Compose profile adds. Up builds them for Linux into
// .thresh/bin, which compose.yaml mounts into the services' containers.
var (
	Base     = []string{"shim-timers", "shim-gateway"}
	Profiles = map[string][]string{
		"reactor":   {"reactor", "shim-streams", "scheduler", "shim-sqs"},
		"edge":      {"edge"},
		"api":       {"api"},
		"compactor": {"compactor", "shim-sqs"},
		"timers":    {"timers", "shim-sqs"},
		"synthetic": {"thresh-load"},
	}
)

// Up starts the stack for project, waits until every service is healthy,
// provisions it, and records its endpoints in .thresh/<project>/endpoints.env.
// m names the overlays it runs with. Each of profiles adds that Compose
// profile's services, built from this checkout. When it fails after
// starting containers, it leaves them for inspection; its error names the
// project, which Down removes.
func Up(ctx context.Context, root, project string, m Mode, profiles ...string) (Endpoints, error) {
	if err := validate(project); err != nil {
		return Endpoints{}, err
	}
	cmds := slices.Clone(Base)
	for _, p := range profiles {
		pc, ok := Profiles[p]
		if !ok {
			return Endpoints{}, fmt.Errorf("devstack: unknown profile %q", p)
		}
		cmds = append(cmds, pc...)
	}
	if err := build(ctx, root, cmds); err != nil {
		return Endpoints{}, err
	}
	unlock, err := Lock(ctx, root, project)
	if err != nil {
		return Endpoints{}, err
	}
	defer unlock()
	e, err := up(ctx, root, project, m, profiles)
	if err != nil {
		return e, fmt.Errorf("devstack: stack %s: %w", project, err)
	}
	return e, nil
}

func up(ctx context.Context, root, project string, m Mode, profiles []string) (Endpoints, error) {
	if err := recordInterpolation(root, project); err != nil {
		return Endpoints{}, err
	}
	args := []string{"up", "--detach", "--wait", "--quiet-pull"}
	for _, p := range profiles {
		args = append([]string{"--profile", p}, args...)
	}
	if _, err := compose(ctx, root, project, m, args...); err != nil {
		return Endpoints{}, err
	}
	e, err := discover(ctx, root, project, m)
	if err != nil {
		return e, err
	}
	if _, err := provision.Run(ctx, provision.NewClients(e.Provision(), Credentials())); err != nil {
		return e, fmt.Errorf("provision: %w", err)
	}
	return e, nil
}

// Ensure starts each of profiles' services that project isn't running,
// and rebuilds the commands of the profiles it is running, recreating a
// profile's services when one of its commands changed, so a reused stack
// runs this checkout's code. It leaves the rest of the stack as it is. It
// holds the stack's lock throughout, so of concurrent callers, even in
// other processes, one starts a profile and the rest find it running.
func Ensure(ctx context.Context, root, project string, m Mode, profiles ...string) error {
	if err := validate(project); err != nil || len(profiles) == 0 {
		return err
	}
	unlock, err := Lock(ctx, root, project)
	if err != nil {
		return err
	}
	defer unlock()
	if err := CheckDrift(ctx, root, project, m); err != nil {
		return err
	}
	out, err := compose(ctx, root, project, m, "--profile", "*", "ps", "--services", "--status", "running")
	if err != nil {
		return err
	}
	running := strings.Fields(out)
	base, err := compose(ctx, root, project, m, "config", "--services")
	if err != nil {
		return err
	}
	var missing, cmds, runningProfiles []string
	svcsOf := map[string][]string{}
	for _, p := range profiles {
		pc, ok := Profiles[p]
		if !ok {
			return fmt.Errorf("devstack: unknown profile %q", p)
		}
		// The services the profile adds to every stack's.
		out, err := compose(ctx, root, project, m, "--profile", p, "config", "--services")
		if err != nil {
			return err
		}
		for _, svc := range strings.Fields(out) {
			if !slices.Contains(strings.Fields(base), svc) {
				svcsOf[p] = append(svcsOf[p], svc)
			}
		}
		if slices.ContainsFunc(svcsOf[p], func(svc string) bool { return !slices.Contains(running, svc) }) {
			missing = append(missing, p)
			cmds = append(cmds, pc...)
		} else {
			runningProfiles = append(runningProfiles, p)
		}
	}
	// The running profiles' commands are built together, once, so a
	// command two profiles share is compared with what the stack runs
	// for both.
	var built []string
	for _, p := range runningProfiles {
		for _, c := range Profiles[p] {
			if !slices.Contains(built, c) {
				built = append(built, c)
			}
		}
	}
	changed, err := rebuild(ctx, root, built)
	if err != nil {
		return err
	}
	var stale []string
	for _, p := range runningProfiles {
		if slices.ContainsFunc(Profiles[p], func(c string) bool { return changed[c] }) {
			for _, svc := range svcsOf[p] {
				if !slices.Contains(stale, svc) {
					stale = append(stale, svc)
				}
			}
		}
	}
	if len(stale) > 0 {
		// Stopping first stops a shim before the function it invokes,
		// Compose stopping dependents first, so the shim finishes the
		// invocations it has in flight rather than leaving their messages
		// to the visibility timeout.
		stop := append([]string{"--profile", "*", "stop"}, stale...)
		if _, err := compose(ctx, root, project, m, stop...); err != nil {
			return fmt.Errorf("devstack: stack %s: stopping %s: %w", project, strings.Join(stale, ", "), err)
		}
		// The functions mount their binaries as single files, so only a
		// new container runs a rebuilt one.
		args := append([]string{"--profile", "*", "up", "--detach", "--wait", "--no-deps", "--force-recreate"}, stale...)
		if _, err := compose(ctx, root, project, m, args...); err != nil {
			return fmt.Errorf("devstack: stack %s: recreating %s: %w", project, strings.Join(stale, ", "), err)
		}
	}
	if len(missing) == 0 {
		return nil
	}
	if err := build(ctx, root, cmds); err != nil {
		return err
	}
	args := []string{"up", "--detach", "--wait", "--quiet-pull", "--no-recreate"}
	for _, p := range missing {
		args = append([]string{"--profile", p}, args...)
	}
	if _, err := compose(ctx, root, project, m, args...); err != nil {
		return fmt.Errorf("devstack: stack %s: %w", project, err)
	}
	return nil
}

// rebuild builds cmds and returns those whose binary changed.
func rebuild(ctx context.Context, root string, cmds []string) (map[string]bool, error) {
	if len(cmds) == 0 {
		return nil, nil
	}
	sums := func() (map[string]string, error) {
		out := map[string]string{}
		for _, c := range cmds {
			b, err := os.ReadFile(filepath.Join(BinDir(root), c))
			if errors.Is(err, fs.ErrNotExist) {
				continue
			}
			if err != nil {
				return nil, err
			}
			sum := sha256.Sum256(b)
			out[c] = hex.EncodeToString(sum[:])
		}
		return out, nil
	}
	before, err := sums()
	if err != nil {
		return nil, err
	}
	if err := build(ctx, root, cmds); err != nil {
		return nil, err
	}
	after, err := sums()
	if err != nil {
		return nil, err
	}
	changed := map[string]bool{}
	for _, c := range cmds {
		if before[c] != after[c] {
			changed[c] = true
		}
	}
	return changed, nil
}

// Exec runs args in the first container of project's service and returns
// what it prints.
func Exec(ctx context.Context, root, project string, m Mode, service string, args ...string) (string, error) {
	if err := validate(project); err != nil {
		return "", err
	}
	return compose(ctx, root, project, m, append([]string{"--profile", "*", "exec", "-T", service}, args...)...)
}

// Restart restarts one of project's services and records the stack's
// endpoints again, as a restarted container publishes new ports.
func Restart(ctx context.Context, root, project string, m Mode, service string) (Endpoints, error) {
	if err := validate(project); err != nil {
		return Endpoints{}, err
	}
	unlock, err := Lock(ctx, root, project)
	if err != nil {
		return Endpoints{}, err
	}
	defer unlock()
	if _, err := compose(ctx, root, project, m, "--profile", "*", "restart", service); err != nil {
		return Endpoints{}, err
	}
	if _, err := compose(ctx, root, project, m, "--profile", "*", "up", "--wait", "--no-recreate", "--no-deps", service); err != nil {
		return Endpoints{}, err
	}
	return discover(ctx, root, project, m)
}

// discover reads the host ports of project's services and records them
// in its endpoints file.
func discover(ctx context.Context, root, project string, m Mode) (Endpoints, error) {
	e := Endpoints{Project: project, Mode: m}
	for _, p := range ports {
		service := p.service
		if m.Offline {
			service = "gateway"
		}
		out, err := compose(ctx, root, project, m, "port", service, p.port)
		if err != nil {
			return e, err
		}
		url := p.scheme + "://" + strings.TrimSpace(out)
		switch p.service {
		case "dynamodb":
			e.DynamoDB = url
		case "sqs":
			e.SQS = url
		case "s3":
			e.S3 = url
		case "moto":
			e.STS, e.SSM, e.KMS = url, url, url
		case "git":
			e.Git = url
		case "shim-timers":
			e.Scheduler = url
		case "shim-gateway":
			e.Gateway = url
		}
	}
	return e, write(root, e)
}

// Down removes project's containers, networks and volumes, and its
// directory under .thresh. It names every overlay and every profile
// whatever the stack started with, so the offline gateway's network and
// the profiles' services go too even when the endpoints file is missing.
// Environment containers a Containers stack's reactor left hold the
// stack's network, so it first stops every service, which ends any
// provisioning in flight, and removes them. A step that fails doesn't
// keep Compose's down from running; when that fails too, Down returns
// every error.
func Down(ctx context.Context, root, project string) error {
	if err := validate(project); err != nil {
		return err
	}
	unlock, err := Lock(ctx, root, project)
	if err != nil {
		return err
	}
	defer unlock()
	_, stopErr := compose(ctx, root, project, everything, "--profile", "*", "stop", "--timeout", "2")
	envErr := removeEnvironments(ctx, project)
	if _, err := compose(ctx, root, project, everything, "--profile", "*", "down", "--volumes", "--remove-orphans"); err != nil {
		return errors.Join(stopErr, envErr, err)
	}
	if current, err := Current(root); err == nil && current == project {
		if err := os.Remove(currentFile(root)); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
	}
	return os.RemoveAll(dir(root, project))
}

// SetCurrent records project as the stack `mise run dev:up` last started
// in this checkout, which Current reports to commands and specs that are
// given no project.
func SetCurrent(root, project string) error {
	return os.WriteFile(currentFile(root), []byte(project+"\n"), 0o644)
}

// Current returns the project SetCurrent recorded.
func Current(root string) (string, error) {
	data, err := os.ReadFile(currentFile(root))
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(data)), nil
}

// Running reports whether every service of project's stack is running.
func Running(ctx context.Context, root, project string, m Mode) (bool, error) {
	if err := validate(project); err != nil {
		return false, err
	}
	out, err := compose(ctx, root, project, m, "ps", "--services", "--status", "running")
	if err != nil {
		return false, err
	}
	running := strings.Fields(out)
	for _, p := range ports {
		if !slices.Contains(running, p.service) {
			return false, nil
		}
	}
	return true, nil
}

// Load reads the endpoints Up recorded for project.
func Load(root, project string) (Endpoints, error) {
	if err := validate(project); err != nil {
		return Endpoints{}, err
	}
	data, err := os.ReadFile(EnvFile(root, project))
	if err != nil {
		return Endpoints{}, fmt.Errorf("devstack: no stack %q in this checkout (run mise run dev:up): %w", project, err)
	}
	vars := map[string]string{}
	sc := bufio.NewScanner(bytes.NewReader(data))
	for sc.Scan() {
		if k, v, ok := strings.Cut(sc.Text(), "="); ok {
			vars[k] = v
		}
	}
	return Endpoints{
		Project:   vars["THRESH_PROJECT"],
		Mode:      Mode{Offline: vars["THRESH_OFFLINE"] == "1", Containers: vars["THRESH_CONTAINERS"] == "1"},
		DynamoDB:  vars["AWS_ENDPOINT_URL_DYNAMODB"],
		SQS:       vars["AWS_ENDPOINT_URL_SQS"],
		S3:        vars["AWS_ENDPOINT_URL_S3"],
		STS:       vars["AWS_ENDPOINT_URL_STS"],
		SSM:       vars["AWS_ENDPOINT_URL_SSM"],
		KMS:       vars["AWS_ENDPOINT_URL_KMS"],
		Scheduler: vars["AWS_ENDPOINT_URL_SCHEDULER"],
		Gateway:   vars["THRESH_GATEWAY_URL"],
		Git:       vars["THRESH_GIT_URL"],
	}, sc.Err()
}

// EnvFile is where Up records project's endpoints.
func EnvFile(root, project string) string {
	return filepath.Join(dir(root, project), "endpoints.env")
}

// Images lists every image the stack's Compose files name, the offline
// gateway's included.
func Images(ctx context.Context, root string) ([]string, error) {
	out, err := compose(ctx, root, "thresh", everything, "config", "--images")
	if err != nil {
		return nil, err
	}
	images := strings.Fields(out)
	slices.Sort(images)
	return slices.Compact(images), nil
}

func validate(project string) error {
	if !projectName.MatchString(project) {
		return fmt.Errorf("devstack: %q is not a Compose project name (lowercase letters, digits, - and _)", project)
	}
	return nil
}

func write(root string, e Endpoints) error {
	if err := os.MkdirAll(dir(root, e.Project), 0o755); err != nil {
		return err
	}
	return os.WriteFile(EnvFile(root, e.Project), []byte(strings.Join(e.Env(), "\n")+"\n"), 0o644)
}

func dir(root, project string) string { return filepath.Join(root, ".thresh", project) }

func currentFile(root string) string { return filepath.Join(root, ".thresh", "current") }

// compose runs the first docker-compose on the PATH, which under mise is
// the version mise.toml pins, not the Compose plugin Docker carries.
func compose(ctx context.Context, root, project string, m Mode, args ...string) (string, error) {
	full := []string{"--project-name", project, "--file", filepath.Join(root, "compose.yaml")}
	if m.Offline {
		full = append(full, "--file", filepath.Join(root, "compose.offline.yaml"))
	}
	if m.Containers {
		full = append(full, "--file", filepath.Join(root, "compose.containers.yaml"))
	}
	if exists(interpolationFile(root, project)) {
		full = append(full, "--env-file", interpolationFile(root, project))
	}
	for attempt := 0; ; attempt++ {
		cmd := exec.CommandContext(ctx, "docker-compose", append(full, args...)...)
		cmd.Dir = root
		var stdout, stderr bytes.Buffer
		cmd.Stdout, cmd.Stderr = &stdout, &stderr
		err := cmd.Run()
		if err == nil {
			return stdout.String(), nil
		}
		// Parallel test processes starting at once can find the daemon's
		// socket refusing connections for a moment.
		if attempt < daemonRetries && strings.Contains(stderr.String(), "Cannot connect to the Docker daemon") {
			select {
			case <-ctx.Done():
			case <-time.After(time.Duration(attempt+1) * 200 * time.Millisecond):
				continue
			}
		}
		return "", fmt.Errorf("docker-compose %s: %w\n%s", strings.Join(args, " "), err, tail(stderr.String(), stderrLines))
	}
}

// stderrLines is how much of a failed Compose command's standard error
// its error keeps: the last lines, which give the reason, after the
// progress lines before them.
const stderrLines = 8

// tail returns the last n lines of s, noting how many it left out.
func tail(s string, n int) string {
	lines := strings.Split(strings.TrimSpace(s), "\n")
	if len(lines) <= n {
		return strings.Join(lines, "\n")
	}
	return fmt.Sprintf("(%d earlier lines)\n%s", len(lines)-n, strings.Join(lines[len(lines)-n:], "\n"))
}

// configHashLabel is the label Compose gives each container: the hash of
// the service definition it was created from, which `docker-compose config
// --hash` prints for the Compose files as they are now.
const configHashLabel = "com.docker.compose.config-hash"

// DriftError reports a stack whose containers were created from service
// definitions the Compose files no longer give.
type DriftError struct {
	Project  string
	Services []string
}

func (e *DriftError) Error() string {
	return fmt.Sprintf("devstack: stack %s runs %s as defined by other Compose files or variables than now; remove it with THRESH_PROJECT=%s mise run dev:down, then start a stack with mise run dev:up or let a suite start one",
		e.Project, strings.Join(e.Services, ", "), e.Project)
}

// composeFiles are every Compose file a stack may run with.
var composeFiles = []string{"compose.yaml", "compose.offline.yaml", "compose.containers.yaml"}

// interpolated matches a variable a Compose file interpolates.
var interpolated = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)`)

// interpolationFile is where Up records the variables project's Compose
// files interpolated when it started.
func interpolationFile(root, project string) string {
	return filepath.Join(dir(root, project), "compose.env")
}

// recordInterpolation writes each variable the Compose files interpolate,
// other than the project's name, that this process's environment sets, so
// every later Compose command for the stack, in any process, defines its
// services as Up did.
func recordInterpolation(root, project string) error {
	var lines []string
	seen := map[string]bool{"COMPOSE_PROJECT_NAME": true}
	for _, f := range composeFiles {
		data, err := os.ReadFile(filepath.Join(root, f))
		if err != nil {
			return err
		}
		for _, m := range interpolated.FindAllSubmatch(data, -1) {
			name := string(m[1])
			if seen[name] {
				continue
			}
			seen[name] = true
			if v, ok := os.LookupEnv(name); ok {
				// Single quotes keep Compose from reading $ or # in the
				// value, and can't hold a quote or a line break.
				if strings.ContainsAny(v, "'\n") {
					return fmt.Errorf("devstack: %s holds a quote or a line break, which a Compose env file can't record", name)
				}
				lines = append(lines, name+"='"+v+"'")
			}
		}
	}
	slices.Sort(lines)
	if err := os.MkdirAll(dir(root, project), 0o755); err != nil {
		return err
	}
	return os.WriteFile(interpolationFile(root, project), []byte(strings.Join(lines, "\n")+"\n"), 0o644)
}

// CheckDrift returns a *DriftError when any of project's containers,
// running or stopped, was created from another definition of its service
// than the Compose files, with m's overlays, give now. It never changes
// the stack: a reused stack may hold state its owner wants.
func CheckDrift(ctx context.Context, root, project string, m Mode) error {
	out, err := compose(ctx, root, project, m, "--profile", "*", "config", "--hash", "*")
	if err != nil {
		return err
	}
	current := map[string]string{}
	for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
		if svc, hash, ok := strings.Cut(line, " "); ok {
			current[svc] = hash
		}
	}
	ps, err := exec.CommandContext(ctx, "docker", "ps", "--all", "--filter", "label=com.docker.compose.project="+project,
		"--format", `{{.Label "com.docker.compose.service"}} {{.Label "`+configHashLabel+`"}}`).Output()
	if err != nil {
		return fmt.Errorf("devstack: listing stack %s's containers: %w", project, err)
	}
	running := map[string][]string{}
	for _, line := range strings.Split(strings.TrimSpace(string(ps)), "\n") {
		svc, hash, _ := strings.Cut(line, " ")
		if svc != "" {
			running[svc] = append(running[svc], hash)
		}
	}
	if stale := Stale(current, running); len(stale) > 0 {
		return &DriftError{Project: project, Services: stale}
	}
	return nil
}

// Stale returns, sorted, each service of running, which maps a service to
// its containers' config hashes, with a container whose hash isn't the
// service's hash in current, or has none. A service current doesn't name
// is left to Compose's --remove-orphans.
func Stale(current map[string]string, running map[string][]string) []string {
	var stale []string
	for svc, hashes := range running {
		want, ok := current[svc]
		if !ok {
			continue
		}
		for _, h := range hashes {
			if h != want {
				stale = append(stale, svc)
				break
			}
		}
	}
	slices.Sort(stale)
	return stale
}

// daemonRetries is how many times compose retries a command the Docker
// daemon refused to connect, over about three seconds in all.
const daemonRetries = 5

// BinDir is where Up builds the commands the stack runs.
func BinDir(root string) string { return filepath.Join(root, ".thresh", "bin") }

// BuildFlags are the go build flags of every binary the stack runs and of
// every deployment package (docs/adr/0009-packaging-and-deployment.md
// "Reproducible builds"): no build host paths, no revision, so a commit
// alone doesn't make Ensure recreate a service, no symbol table or
// debugging data, and no RPC mode for the deprecated go1.x runtime.
var BuildFlags = []string{"-trimpath", "-buildvcs=false", "-ldflags=-s -w", "-tags=lambda.norpc"}

// build compiles each of cmds for Linux on the host's architecture, which
// is the architecture Docker runs containers on by default.
func build(ctx context.Context, root string, cmds []string) error {
	args := append([]string{"build"}, BuildFlags...)
	args = append(args, "-o", BinDir(root)+string(filepath.Separator))
	for _, c := range cmds {
		args = append(args, "./cmd/"+c)
	}
	cmd := exec.CommandContext(ctx, "go", args...)
	cmd.Dir = root
	// GOWORK=off builds the module alone, as the deployment packages are
	// (internal/tools/lambdazip), whatever go.work lies above root.
	cmd.Env = append(os.Environ(), "GOWORK=off", "CGO_ENABLED=0", "GOOS=linux", "GOARCH="+runtime.GOARCH)
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("devstack: build %s: %w\n%s", strings.Join(cmds, ", "), err, bytes.TrimSpace(out))
	}
	return nil
}

func exists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

// RunLabel is the label, with the project as its value, that a Containers
// stack's environments carry: internal/exec/local's run label, as
// compose.containers.yaml sets the reactor's run ID to the project.
const RunLabel = "thresh.run_id"

// removeEnvironments removes every container labelled as project's
// environment, through the docker CLI on the PATH.
func removeEnvironments(ctx context.Context, project string) error {
	out, err := exec.CommandContext(ctx, "docker", "ps", "--all", "--quiet", "--filter", "label="+RunLabel+"="+project).Output()
	if err != nil {
		return fmt.Errorf("devstack: listing stack %s's environments: %w", project, err)
	}
	ids := strings.Fields(string(out))
	if len(ids) == 0 {
		return nil
	}
	if out, err := exec.CommandContext(ctx, "docker", append([]string{"rm", "--force", "--volumes"}, ids...)...).CombinedOutput(); err != nil {
		return fmt.Errorf("devstack: removing stack %s's environments: %w\n%s", project, err, bytes.TrimSpace(out))
	}
	return nil
}
