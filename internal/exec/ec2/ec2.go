// Package ec2 is the EC2 Fleet backend: one instant Spot fleet of one
// instance per environment, the instance booting the environment image
// (docs/adr/0002-execution-model.md "EC2 Fleet backend").
//
// The backend is stateless, as the reactor that runs it is: it finds an
// environment's instance by the instance's thresh:env-id tag, and learns
// what happens to the instance from EC2's events, which EventBridge
// delivers to the reactor and the reactor hands to Observe.
package ec2

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/steading-ai/thresh/internal/exec"
)

// Name is the backend's name in a queue template.
const Name = "ec2"

// Instance is one EC2 instance of an environment.
type Instance struct {
	ID string
	// EnvID is the instance's thresh:env-id tag, empty on an instance
	// Thresh didn't launch.
	EnvID string
	// State is EC2's name for the instance's state, such as pending,
	// running, shutting-down or terminated.
	State string
}

// Gone reports whether the instance has ended or is ending.
func (i Instance) Gone() bool { return i.State == "shutting-down" || i.State == "terminated" }

// Launch is one environment's instant fleet.
type Launch struct {
	EnvID, JobID, Queue string
	// Credential is the name of the parameter holding the acquisition
	// token.
	Credential string
	// Endpoint is the edge's base URL, without /v3.
	Endpoint string
	// Arch is the queue's architecture, arm64 or amd64.
	Arch string
	// Image is the queue's image: an AMI ID, or any other name, such as
	// latest, for the newest environment image built for Arch.
	Image string
	// Types are the instance types the fleet may choose from.
	Types []string
	// DiskGiB sizes the root volume.
	DiskGiB int
	// Attempt is the environment's exec.EnvSpec.Attempt.
	Attempt int
}

// LaunchError is one of the errors an instant fleet returns for capacity
// it couldn't launch.
type LaunchError struct {
	Code, Message string
}

// API is what the backend needs of EC2 and SSM. internal/adapters/fleet
// implements it.
type API interface {
	// Launch requests one instance and returns its ID, or the fleet's
	// errors when it launched none. err is for the request itself.
	Launch(ctx context.Context, l Launch) (id string, errs []LaunchError, err error)
	// Instances returns the instances tagged with envID, in any state EC2
	// still reports.
	Instances(ctx context.Context, envID string) ([]Instance, error)
	// Instance returns one instance, with ok false when EC2 doesn't know
	// it.
	Instance(ctx context.Context, id string) (i Instance, ok bool, err error)
	// Terminate terminates instances.
	Terminate(ctx context.Context, ids []string) error
	// Bind lets the instance alone read the credential, by tagging the
	// parameter with the instance's ARN (docs/security.md "Acquisition
	// token").
	Bind(ctx context.Context, credential, instanceID string) error
}

// ThrottledError is an API error that EC2 throttled.
type ThrottledError struct{ Err error }

func (e *ThrottledError) Error() string { return "ec2: throttled: " + e.Err.Error() }
func (e *ThrottledError) Unwrap() error { return e.Err }

// Config configures the backend.
type Config struct {
	API API
	// Limits is the rate Provision accepts requests at.
	Limits exec.Limits
	// RetryAfter is how long the scheduler waits after the fleet found no
	// capacity; CapacityRetry when zero.
	RetryAfter time.Duration
	Now        func() time.Time
	// Report, when set, records the events Observe reports in place of
	// the sink, and its error fails Observe, so EC2's event is delivered
	// again rather than lost.
	Report func(context.Context, exec.Event) error
}

// DefaultLimits is the backend's rate-limit hint: EC2's RunInstances
// bucket refills at 2 instances a second
// (https://docs.aws.amazon.com/ec2/latest/devguide/ec2-api-throttling.html),
// and a burst of 20 environments is more than a deployment's Spot vCPU
// quota launches at once.
var DefaultLimits = exec.Limits{Rate: 2, Burst: 20}

// CapacityRetry is how long to wait after a fleet found no Spot capacity
// before asking again.
const CapacityRetry = 30 * time.Second

// SpotNotice is how long before reclaiming a Spot instance EC2 warns
// (https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/spot-instance-termination-notices.html).
const SpotNotice = 2 * time.Minute

// Backend is the EC2 Fleet backend.
type Backend struct {
	c      Config
	sink   exec.Sink
	bucket *exec.Bucket
}

var _ exec.Backend = (*Backend)(nil)

// New returns a backend reporting to sink.
func New(c Config, sink exec.Sink) *Backend {
	if c.Now == nil {
		c.Now = time.Now
	}
	if c.RetryAfter == 0 {
		c.RetryAfter = CapacityRetry
	}
	return &Backend{c: c, sink: sink, bucket: exec.NewBucket(c.Limits, c.Now)}
}

// Limits implements exec.Backend.
func (b *Backend) Limits() exec.Limits { return b.c.Limits }

// Provision implements exec.Backend. An environment that already has an
// instance gets that instance's handle, and nothing starts, even beyond
// the rate limit. An environment whose fleet fails for a reason waiting
// won't cure is reported failed, then terminated.
func (b *Backend) Provision(ctx context.Context, spec exec.EnvSpec) (exec.Handle, error) {
	types, err := Types(spec.Template.Resources)
	if err != nil {
		return exec.Handle{}, &exec.CapacityError{Reason: err.Error()}
	}
	existing, err := b.c.API.Instances(ctx, spec.ID)
	if err != nil {
		return exec.Handle{}, b.apiErr(err)
	}
	if len(existing) > 0 {
		i := existing[0]
		if !i.Gone() {
			if err := b.c.API.Bind(ctx, spec.BootstrapCredential, i.ID); err != nil {
				return exec.Handle{}, b.apiErr(err)
			}
		}
		return exec.Handle{EnvID: spec.ID, Ref: i.ID}, nil
	}
	if ok, wait := b.bucket.Take(); !ok {
		return exec.Handle{}, &exec.CapacityError{Retryable: wait >= 0, RetryAfter: wait, Reason: "ec2: over the backend's request rate"}
	}
	id, errs, err := b.c.API.Launch(ctx, Launch{
		EnvID: spec.ID, JobID: spec.JobID, Queue: spec.Queue, Credential: spec.BootstrapCredential,
		Endpoint: strings.TrimSuffix(strings.TrimSuffix(spec.Endpoint, "/"), "/v3"), Arch: spec.Template.Resources.Arch, Image: spec.Template.Image,
		Types: types, DiskGiB: DiskGiB(spec.Template.Resources.DiskMiB), Attempt: spec.Attempt,
	})
	if err != nil {
		return exec.Handle{}, b.apiErr(err)
	}
	if id == "" {
		if reason, ok := capacity(errs); ok {
			return exec.Handle{}, &exec.CapacityError{Retryable: true, RetryAfter: b.c.RetryAfter, Reason: reason}
		}
		// Nothing launched, so nothing is left to terminate.
		b.sink.Emit(exec.Event{EnvID: spec.ID, Kind: exec.Failed, At: b.c.Now(), Reason: describe(errs)})
		b.sink.Emit(exec.Event{EnvID: spec.ID, Kind: exec.Terminated, At: b.c.Now()})
		return exec.Handle{EnvID: spec.ID}, nil
	}
	if err := b.c.API.Bind(ctx, spec.BootstrapCredential, id); err != nil {
		// The provisioner's retry finds the instance by its tags and binds
		// it then; one never bound powers itself off.
		return exec.Handle{}, b.apiErr(err)
	}
	b.sink.Emit(exec.Event{EnvID: spec.ID, Kind: exec.Launched, At: b.c.Now(), Ref: id})
	return exec.Handle{EnvID: spec.ID, Ref: id}, nil
}

// apiErr makes a throttled request a retryable CapacityError.
func (b *Backend) apiErr(err error) error {
	var throttled *ThrottledError
	if errors.As(err, &throttled) {
		return &exec.CapacityError{Retryable: true, RetryAfter: time.Second, Reason: err.Error()}
	}
	return err
}

// NoImageBuilt is the launch error of a queue naming the newest
// environment image for an architecture none has been built for yet:
// waiting for the image build may cure it.
const NoImageBuilt = "thresh:NoImageBuilt"

// capacityCodes are the fleet errors that waiting may cure
// (https://docs.aws.amazon.com/AWSEC2/latest/APIReference/errors-overview.html),
// and NoImageBuilt.
var capacityCodes = []string{
	NoImageBuilt,
	"InsufficientInstanceCapacity", "InsufficientCapacity", "InsufficientHostCapacity",
	"MaxSpotInstanceCountExceeded", "VcpuLimitExceeded", "InstanceLimitExceeded",
	"SpotMaxPriceTooLow", "UnfulfillableCapacity", "RequestLimitExceeded",
	"InsufficientFreeAddressesInSubnet",
}

// capacity reports whether any error is one waiting may cure, and says
// which. A fleet reports an error for each pool it tried, so one pool
// short of capacity is reason to try again whatever the others said.
func capacity(errs []LaunchError) (string, bool) {
	if len(errs) == 0 {
		return "ec2: the fleet launched nothing and gave no reason", true
	}
	if slices.ContainsFunc(errs, func(e LaunchError) bool { return slices.Contains(capacityCodes, e.Code) }) {
		return "ec2: no capacity: " + describe(errs), true
	}
	return "", false
}

func describe(errs []LaunchError) string {
	if len(errs) == 0 {
		return "ec2: the fleet launched nothing"
	}
	var out string
	for i, e := range errs {
		if i > 0 {
			out += "; "
		}
		out += e.Code + ": " + e.Message
	}
	return out
}

// Terminate implements exec.Backend. It reports nothing itself: EC2's
// events report the instance ending.
func (b *Backend) Terminate(ctx context.Context, envID string) error {
	instances, err := b.c.API.Instances(ctx, envID)
	if err != nil {
		return err
	}
	var live []string
	for _, i := range instances {
		if i.State != "terminated" {
			live = append(live, i.ID)
		}
	}
	if len(live) == 0 {
		return nil
	}
	return b.c.API.Terminate(ctx, live)
}

// Describe implements exec.Backend: an environment is known while its
// instance hasn't terminated.
func (b *Backend) Describe(ctx context.Context, envID string) (exec.Handle, error) {
	instances, err := b.c.API.Instances(ctx, envID)
	if err != nil {
		return exec.Handle{}, err
	}
	for _, i := range instances {
		if i.State != "terminated" {
			return exec.Handle{EnvID: envID, Ref: i.ID}, nil
		}
	}
	return exec.Handle{}, exec.ErrUnknown
}

// Notice is one of EC2's events about an instance, as EventBridge
// delivers it
// (https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/monitoring-instance-state-changes.html).
type Notice struct {
	InstanceID string
	// State is the instance's new state, for a state-change notification.
	State string
	// Interruption is true for a Spot interruption warning.
	Interruption bool
	At           time.Time
}

// Observe reports what a notice says about an environment's instance. A
// notice about an instance Thresh didn't launch, or one EC2 no longer
// knows, is dropped.
func (b *Backend) Observe(ctx context.Context, n Notice) error {
	i, ok, err := b.c.API.Instance(ctx, n.InstanceID)
	if err != nil {
		return fmt.Errorf("ec2: instance %s: %w", n.InstanceID, err)
	}
	if !ok {
		// EC2 describes an instance for some time after it ends, so one
		// it doesn't know yet was only just launched.
		return fmt.Errorf("ec2: instance %s isn't described yet", n.InstanceID)
	}
	if i.EnvID == "" {
		return nil
	}
	at := n.At
	if at.IsZero() {
		at = b.c.Now()
	}
	ev := exec.Event{EnvID: i.EnvID, At: at, Ref: i.ID}
	var evs []exec.Event
	switch {
	case n.Interruption:
		ev.Kind, ev.NoticeAt = exec.Interrupted, at.Add(SpotNotice)
		evs = append(evs, ev)
	case n.State == "running":
		ev.Kind = exec.Running
		evs = append(evs, ev)
	case n.State == "terminated":
		// Only the end reports it, since an environment exits once. The
		// provisioner drops Exited once Terminate has drained the
		// environment; without Terminate, the instance ended itself.
		ev.Kind, ev.Reason = exec.Exited, "the instance terminated"
		evs = append(evs, ev)
		ev.Kind, ev.Reason = exec.Terminated, ""
		evs = append(evs, ev)
	}
	for _, ev := range evs {
		if b.c.Report == nil {
			b.sink.Emit(ev)
			continue
		}
		if err := b.c.Report(ctx, ev); err != nil {
			return fmt.Errorf("ec2: reporting %s on %s: %w", ev.Kind, ev.EnvID, err)
		}
	}
	return nil
}
