// Package local is the container execution backend: each environment is a
// container started from the queue template's image through the Docker
// Engine API, which Podman also serves (docs/adr/0002-execution-model.md).
// It runs the local stack's environments and passes internal/exec/contract.
package local

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	cerrdefs "github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/api/types/network"
	"github.com/moby/moby/client"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"

	"github.com/steading-ai/thresh/internal/exec"
)

// The labels every environment container carries.
const (
	LabelEnvID = "thresh.env_id"
	LabelJobID = "thresh.job_id"
	// LabelRunID names the deployment the container belongs to; a backend
	// sees only its own deployment's containers.
	LabelRunID = "thresh.run_id"
)

// DefaultLimits is the rate-limit hint of a Backend configured with none.
var DefaultLimits = exec.Limits{Rate: 5, Burst: 10}

// Config configures a Backend.
type Config struct {
	// Client reaches the container runtime. New builds one from
	// DOCKER_HOST and the other DOCKER_* variables when it is nil.
	Client *client.Client
	// RunID names this deployment. Its containers carry it as
	// LabelRunID, and it must be unique per deployment and per test run.
	RunID string
	// Network is the network every environment joins, such as the local
	// stack's, so it reaches the edge and SSM by their service names.
	Network string
	// SSMEndpoint is the URL, as an environment sees it, of the SSM
	// endpoint it reads its acquisition token from, and SSMRegion its
	// region.
	SSMEndpoint, SSMRegion string
	// STSEndpoint is the URL, as an environment sees it, of the STS
	// endpoint its job's AWS SDK calls with the session the edge's
	// credential endpoint serves; an environment gets AWS_ENDPOINT_URL_STS
	// and AWS_REGION, as SSMRegion, when it is set.
	STSEndpoint string
	// TrustVolume is a volume whose gateway.TrustDir holds a CA every
	// environment trusts besides the system's, such as the local stack's
	// gateway CA (docs/local-limitations.md); none when empty.
	TrustVolume string
	// ExtraHosts are host-to-address mappings added to every environment,
	// such as host.docker.internal:host-gateway.
	ExtraHosts []string
	// Command, when set, replaces the image's command.
	Command []string
	// Ready, when set, is a command run inside the environment whose
	// success means the agent's entry point runs: Running is reported
	// when it first succeeds. When nil, Running is reported once the
	// container starts.
	Ready []string
	// StopGrace is how long Terminate waits for an environment to stop
	// before killing it, rounded up to whole seconds; 10 seconds when
	// zero.
	StopGrace time.Duration
	// Limits is the rate-limit hint Provision enforces; DefaultLimits when
	// zero.
	Limits exec.Limits
	// Log receives the backend's own records. They name environments and
	// containers, never an environment's variables.
	Log *slog.Logger
	// Now is the clock; time.Now when nil.
	Now func() time.Time
}

// Backend runs environments as containers.
type Backend struct {
	cfg    Config
	cli    *client.Client
	ownCli bool
	sink   exec.Sink
	log    *slog.Logger

	mu     sync.Mutex
	closed bool
	envs   map[string]*env
	bucket *exec.Bucket

	notes  chan note
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// env is what the backend knows of one environment.
type env struct {
	id string
	// launching is true from Provision until the container has started
	// or failed to.
	launching   bool
	terminating bool

	// Event state, read and written only by the event loop.
	launched, started, running, ended, terminated bool
	oom                                           bool
	pendingFail                                   string
	pendingExit                                   *int
}

var _ exec.Backend = (*Backend)(nil)

// New starts a backend reporting to sink. Close stops it.
func New(cfg Config, sink exec.Sink) (*Backend, error) {
	if cfg.RunID == "" {
		return nil, errors.New("local: Config.RunID is empty")
	}
	if cfg.StopGrace < 0 {
		return nil, errors.New("local: Config.StopGrace is negative")
	}
	if cfg.StopGrace == 0 {
		cfg.StopGrace = 10 * time.Second
	}
	if cfg.Limits == (exec.Limits{}) {
		cfg.Limits = DefaultLimits
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Log == nil {
		cfg.Log = slog.New(slog.DiscardHandler)
	}
	b := &Backend{
		cfg:    cfg,
		cli:    cfg.Client,
		sink:   sink,
		log:    cfg.Log.With("backend", "local", "run_id", cfg.RunID),
		envs:   map[string]*env{},
		bucket: exec.NewBucket(cfg.Limits, cfg.Now),
		notes:  make(chan note, 256),
	}
	if b.cli == nil {
		cli, err := client.New(client.FromEnv)
		if err != nil {
			return nil, fmt.Errorf("local: container runtime client: %w", err)
		}
		b.cli, b.ownCli = cli, true
	}
	b.ctx, b.cancel = context.WithCancel(context.Background())
	subscribed := make(chan struct{})
	b.wg.Add(2)
	go b.watch(cfg.Now(), subscribed)
	go b.loop()
	<-subscribed
	return b, nil
}

// Close stops watching the runtime and drops any event not yet reported.
// It leaves containers as they are; Terminate or Reap removes them.
func (b *Backend) Close() error {
	b.mu.Lock()
	b.closed = true
	b.mu.Unlock()
	b.cancel()
	b.wg.Wait()
	if b.ownCli {
		return b.cli.Close()
	}
	return nil
}

// errClosed is Provision's error once Close has been called.
var errClosed = errors.New("local: backend closed")

// Limits returns the rate-limit hint Provision enforces.
func (b *Backend) Limits() exec.Limits { return b.cfg.Limits }

// ContainerName is the name of an environment's container.
func ContainerName(envID string) string { return "thresh-env-" + envID }

// validID is what a container name may hold after its prefix.
var validID = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]*$`)

// TrustPath is where an environment sees TrustVolume's CA, which
// SSL_CERT_DIR names after the system's certificates.
const TrustPath = "/etc/thresh/trust"

// trustSubpath is the directory of TrustVolume an environment mounts: the
// CA's certificate, never its key (gateway.TrustDir).
const trustSubpath = "trust"

// backendVars are the variables beside THRESH_* the backend sets, which a
// spec may not override.
var backendVars = []string{"SSL_CERT_DIR", "AWS_ENDPOINT_URL_STS", "AWS_REGION"}

// edgePath ends the edge's URL an EnvSpec names. The agent image takes
// the URL before it as THRESH_ENDPOINT, and adds it back as the agent's
// --endpoint (images/agent/entrypoint.sh).
const edgePath = "/v3"

func validate(spec exec.EnvSpec) error {
	if !validID.MatchString(spec.ID) {
		return fmt.Errorf("local: environment ID %q can't name a container", spec.ID)
	}
	if spec.Template.Image == "" {
		return fmt.Errorf("local: environment %s has no image", spec.ID)
	}
	if !strings.HasSuffix(spec.Endpoint, edgePath) {
		return fmt.Errorf("local: environment %s's endpoint %q isn't the edge's %s URL", spec.ID, spec.Endpoint, edgePath)
	}
	for k := range spec.Env {
		if strings.HasPrefix(k, "THRESH_") || slices.Contains(backendVars, k) {
			return fmt.Errorf("local: environment %s sets %s, a name the backend reserves", spec.ID, k)
		}
	}
	return nil
}

// Provision creates and starts the environment's container, named
// ContainerName(spec.ID), and returns before it has started.
func (b *Backend) Provision(ctx context.Context, spec exec.EnvSpec) (exec.Handle, error) {
	if err := validate(spec); err != nil {
		return exec.Handle{}, err
	}
	if b.known(spec.ID) {
		return handle(spec.ID), nil
	}
	// A container an earlier backend of this deployment started.
	if found, err := b.find(ctx, spec.ID); err != nil {
		return exec.Handle{}, err
	} else if found {
		b.adopt(spec.ID)
		return handle(spec.ID), nil
	}

	b.mu.Lock()
	if b.envs[spec.ID] != nil {
		b.mu.Unlock()
		return handle(spec.ID), nil
	}
	if b.closed {
		b.mu.Unlock()
		return exec.Handle{}, errClosed
	}
	if ok, wait := b.bucket.Take(); !ok {
		b.mu.Unlock()
		return exec.Handle{}, &exec.CapacityError{Retryable: true, RetryAfter: wait, Reason: "local backend rate limit"}
	}
	b.envs[spec.ID] = &env{id: spec.ID, launching: true}
	b.wg.Add(1)
	b.mu.Unlock()

	b.log.Info("provisioning environment", "env_id", spec.ID, "job_id", spec.JobID, "image", spec.Template.Image)
	go b.launch(spec)
	return handle(spec.ID), nil
}

// handle is an environment's handle. Its Ref is the container's name,
// which the runtime takes wherever it takes an ID and which is known
// before the container exists.
func handle(id string) exec.Handle {
	return exec.Handle{EnvID: id, Ref: ContainerName(id)}
}

func (b *Backend) known(id string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.envs[id] != nil
}

// adopt records an environment whose container this backend didn't start.
func (b *Backend) adopt(id string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.envs[id] == nil {
		b.envs[id] = &env{id: id}
	}
}

// find reports whether an environment's container exists in this
// deployment.
func (b *Backend) find(ctx context.Context, id string) (bool, error) {
	res, err := b.cli.ContainerInspect(ctx, ContainerName(id), client.ContainerInspectOptions{})
	if cerrdefs.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("local: inspect environment %s: %w", id, err)
	}
	c := res.Container
	return c.Config != nil && c.Config.Labels[LabelRunID] == b.cfg.RunID && c.Config.Labels[LabelEnvID] == id, nil
}

// launch creates and starts the container, then removes it if Terminate
// came first.
func (b *Backend) launch(spec exec.EnvSpec) {
	defer b.wg.Done()
	ctx := b.ctx
	res, err := b.cli.ContainerCreate(ctx, b.createOptions(spec))
	if err != nil {
		b.log.Warn("environment container not created", "env_id", spec.ID, "error", err)
		b.mu.Lock()
		b.envs[spec.ID].launching = false
		b.mu.Unlock()
		b.post(note{kind: noteCreateFailed, id: spec.ID, reason: "create container: " + err.Error()})
		return
	}
	b.mu.Lock()
	s := b.envs[spec.ID]
	if s.terminating {
		s.launching = false
	}
	terminating := s.terminating
	b.mu.Unlock()
	if terminating {
		b.post(note{kind: noteStartDone, id: spec.ID})
		b.removeAfterLaunch(ctx, spec.ID)
		return
	}

	_, err = b.cli.ContainerStart(ctx, res.ID, client.ContainerStartOptions{})
	b.mu.Lock()
	s.launching = false
	terminating = s.terminating
	b.mu.Unlock()
	if err != nil {
		b.log.Warn("environment container not started", "env_id", spec.ID, "container", res.ID, "error", err)
		b.post(note{kind: noteStartFailed, id: spec.ID, reason: "start container: " + err.Error()})
	} else {
		b.post(note{kind: noteStartDone, id: spec.ID})
	}
	if terminating {
		b.removeAfterLaunch(ctx, spec.ID)
	}
}

func (b *Backend) createOptions(spec exec.EnvSpec) client.ContainerCreateOptions {
	env := []string{
		"THRESH_ENV_ID=" + spec.ID,
		"THRESH_JOB_ID=" + spec.JobID,
		"THRESH_QUEUE=" + spec.Queue,
		"THRESH_ENDPOINT=" + strings.TrimSuffix(spec.Endpoint, edgePath),
		"THRESH_BOOTSTRAP_CREDENTIAL=" + spec.BootstrapCredential,
		"THRESH_SSM_ENDPOINT=" + b.cfg.SSMEndpoint,
		"THRESH_SSM_REGION=" + b.cfg.SSMRegion,
	}
	if b.cfg.STSEndpoint != "" {
		env = append(env, "AWS_ENDPOINT_URL_STS="+b.cfg.STSEndpoint, "AWS_REGION="+b.cfg.SSMRegion)
	}
	if b.cfg.TrustVolume != "" {
		env = append(env, "SSL_CERT_DIR=/etc/ssl/certs:"+TrustPath)
	}
	for _, k := range slices.Sorted(maps.Keys(spec.Env)) {
		env = append(env, k+"="+spec.Env[k])
	}
	cfg := &container.Config{
		Image: spec.Template.Image,
		Env:   env,
		Cmd:   b.cfg.Command,
		Labels: map[string]string{
			LabelEnvID: spec.ID,
			LabelJobID: spec.JobID,
			LabelRunID: b.cfg.RunID,
		},
	}
	if b.cfg.Ready != nil {
		cfg.Healthcheck = &container.HealthConfig{
			Test:     append([]string{"CMD"}, b.cfg.Ready...),
			Interval: 250 * time.Millisecond,
			Timeout:  5 * time.Second,
			Retries:  1 << 20,
		}
	}
	r := spec.Template.Resources
	host := &container.HostConfig{
		ExtraHosts:  b.cfg.ExtraHosts,
		SecurityOpt: []string{"no-new-privileges:true"},
		CapDrop:     []string{"ALL"},
		Resources: container.Resources{
			NanoCPUs: int64(r.MilliCPU) * 1_000_000,
			Memory:   int64(r.MemoryMiB) << 20,
			// Swap equal to memory allows none, so the limit is strict.
			MemorySwap: int64(r.MemoryMiB) << 20,
		},
	}
	if b.cfg.TrustVolume != "" {
		host.Mounts = []mount.Mount{{
			Type: mount.TypeVolume, Source: b.cfg.TrustVolume, Target: TrustPath, ReadOnly: true,
			VolumeOptions: &mount.VolumeOptions{NoCopy: true, Subpath: trustSubpath},
		}}
	}
	opts := client.ContainerCreateOptions{Config: cfg, HostConfig: host, Name: ContainerName(spec.ID)}
	if b.cfg.Network != "" {
		host.NetworkMode = container.NetworkMode(b.cfg.Network)
		opts.NetworkingConfig = &network.NetworkingConfig{
			EndpointsConfig: map[string]*network.EndpointSettings{b.cfg.Network: {}},
		}
	}
	if r.Arch != "" {
		opts.Platform = &ocispec.Platform{OS: "linux", Architecture: r.Arch}
	}
	return opts
}

// Terminate stops the environment's container, waiting StopGrace, then
// removes it.
func (b *Backend) Terminate(ctx context.Context, id string) error {
	b.mu.Lock()
	s := b.envs[id]
	b.mu.Unlock()
	if s == nil {
		found, err := b.find(ctx, id)
		if err != nil || !found {
			return err
		}
		b.adopt(id)
	}
	b.mu.Lock()
	s = b.envs[id]
	if s.terminating {
		launching := s.launching
		b.mu.Unlock()
		// A launch still in flight removes the container itself; a
		// repeat removes whatever is left.
		if launching {
			return nil
		}
		return b.reportRemoval(id, b.remove(ctx, id))
	}
	s.terminating = true
	launching := s.launching
	b.mu.Unlock()
	b.log.Info("terminating environment", "env_id", id)
	if launching {
		return nil
	}
	return b.reportRemoval(id, b.remove(ctx, id))
}

// removeAfterLaunch removes the container of an environment whose
// Terminate came while it launched. A failure is left for Reap to retry,
// since Terminate has already returned.
func (b *Backend) removeAfterLaunch(ctx context.Context, id string) {
	if err := b.reportRemoval(id, b.remove(ctx, id)); err != nil {
		b.log.Warn("environment container not removed; Reap removes it", "env_id", id, "error", err)
	}
}

// errGone is remove's report that no container was left to remove.
var errGone = errors.New("local: container already gone")

// remove stops and removes an environment's container.
func (b *Backend) remove(ctx context.Context, id string) error {
	name := ContainerName(id)
	grace := int((b.cfg.StopGrace + time.Second - 1) / time.Second)
	_, err := b.cli.ContainerStop(ctx, name, client.ContainerStopOptions{Timeout: &grace})
	if cerrdefs.IsNotFound(err) {
		return errGone
	}
	if err != nil {
		b.log.Warn("environment container didn't stop; removing it anyway", "env_id", id, "error", err)
	}
	_, err = b.cli.ContainerRemove(ctx, name, client.ContainerRemoveOptions{Force: true, RemoveVolumes: true})
	if cerrdefs.IsNotFound(err) {
		return errGone
	}
	if err != nil && !isRemovalInProgress(err) {
		return fmt.Errorf("local: remove environment %s: %w", id, err)
	}
	return nil
}

// reportRemoval turns a removal that found nothing into the environment's
// end: the runtime reports no destroy for a container already gone.
func (b *Backend) reportRemoval(id string, err error) error {
	if errors.Is(err, errGone) {
		b.post(note{kind: noteGone, id: id})
		return nil
	}
	return err
}

// isRemovalInProgress reports the runtime's answer to a second removal of
// a container it is already removing.
func isRemovalInProgress(err error) bool {
	return cerrdefs.IsConflict(err) && strings.Contains(err.Error(), "already in progress")
}

// Describe returns the environment's handle. One this backend is
// terminating is described by whether its container still exists, so once
// it is removed Describe returns exec.ErrUnknown; one whose launch is in
// flight is still known, since the launch removes its container itself.
func (b *Backend) Describe(ctx context.Context, id string) (exec.Handle, error) {
	b.mu.Lock()
	s := b.envs[id]
	settled := s != nil && (!s.terminating || s.launching)
	b.mu.Unlock()
	if settled {
		return handle(id), nil
	}
	found, err := b.find(ctx, id)
	if err != nil {
		return exec.Handle{}, err
	}
	if !found {
		return exec.Handle{}, exec.ErrUnknown
	}
	return handle(id), nil
}
