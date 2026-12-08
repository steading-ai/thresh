package synthetic

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/steading-ai/thresh/internal/exec"
)

// Resolver reads an environment's acquisition token by the reference its
// spec carries (exec.EnvSpec.BootstrapCredential), as the environment
// itself would.
type Resolver interface {
	Resolve(ctx context.Context, ref string) (string, error)
}

// ResolverFunc adapts a function to a Resolver.
type ResolverFunc func(ctx context.Context, ref string) (string, error)

// Resolve calls f.
func (f ResolverFunc) Resolve(ctx context.Context, ref string) (string, error) { return f(ctx, ref) }

// Runner runs an environment's agent with its acquisition token until it
// exits or ctx is done.
type Runner func(ctx context.Context, spec exec.EnvSpec, token string) Result

// DefaultLimits is the rate-limit hint of a driver configured with none:
// as fast as a laptop's stack takes environments.
var DefaultLimits = exec.Limits{Rate: 50, Burst: 100}

// DriverOptions configure a Driver.
type DriverOptions struct {
	// Resolver reads acquisition tokens. Required.
	Resolver Resolver
	// Run runs an environment's agent; an Agent speaking to the spec's
	// endpoint when nil.
	Run Runner
	// Client sends the agents' requests; http.DefaultClient when nil.
	Client *http.Client
	// Limits is the rate Provision accepts environments at, shared by
	// every backend that reaches the driver; DefaultLimits when zero.
	Limits exec.Limits
	// Log receives the driver's records and its agents'.
	Log *slog.Logger
	// Now is the clock; time.Now when nil.
	Now func() time.Time
}

// Driver hosts synthetic environments: each is a goroutine running one
// agent. It is the state behind the synthetic backend, which reaches it
// over the control API Handler serves, so the agents run in the load
// driver's process, not the control plane's.
type Driver struct {
	o      DriverOptions
	bucket *exec.Bucket

	mu     sync.Mutex
	envs   map[string]*environment
	events []exec.Event
	// more is closed when an event is queued.
	more chan struct{}
}

type envState int

const (
	booting envState = iota
	running
	ended
	terminated
)

type environment struct {
	handle exec.Handle
	state  envState
	cancel context.CancelFunc
}

// NewDriver returns a driver with no environments.
func NewDriver(o DriverOptions) *Driver {
	if o.Limits == (exec.Limits{}) {
		o.Limits = DefaultLimits
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	if o.Log == nil {
		o.Log = slog.New(slog.DiscardHandler)
	}
	if o.Run == nil {
		o.Run = func(ctx context.Context, spec exec.EnvSpec, token string) Result {
			a := &Agent{
				Endpoint: spec.Endpoint, Token: token, JobID: spec.JobID, Queue: spec.Queue,
				Name: "synthetic-" + spec.ID, Client: o.Client, Log: o.Log.With("env_id", spec.ID, "job_id", spec.JobID),
			}
			return a.Run(ctx)
		}
	}
	return &Driver{o: o, bucket: exec.NewBucket(o.Limits, o.Now), envs: map[string]*environment{}, more: make(chan struct{})}
}

// Limits is the driver's rate-limit hint.
func (d *Driver) Limits() exec.Limits { return d.o.Limits }

// Provision starts spec's environment, idempotently by its ID: a repeat
// returns the same handle and starts nothing, even once the environment
// is terminated. Beyond its limits it returns a *exec.CapacityError.
func (d *Driver) Provision(spec exec.EnvSpec) (exec.Handle, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if e, ok := d.envs[spec.ID]; ok {
		return e.handle, nil
	}
	if spec.ID == "" || spec.JobID == "" {
		return exec.Handle{}, errors.New("synthetic: a spec needs an environment ID and a job ID")
	}
	if ok, wait := d.bucket.Take(); !ok {
		d.o.Log.Info("provision requested", "env_id", spec.ID, "job_id", spec.JobID, "admitted", false)
		if wait < 0 {
			return exec.Handle{}, &exec.CapacityError{Reason: "rate limit admits no requests"}
		}
		return exec.Handle{}, &exec.CapacityError{Retryable: true, RetryAfter: wait, Reason: "rate limited"}
	}
	d.o.Log.Info("provision requested", "env_id", spec.ID, "job_id", spec.JobID, "admitted", true)
	ctx, cancel := context.WithCancel(context.Background())
	e := &environment{handle: exec.Handle{EnvID: spec.ID, Ref: "synthetic-" + spec.ID}, cancel: cancel}
	d.envs[spec.ID] = e
	d.emit(exec.Event{EnvID: spec.ID, Kind: exec.Launched, Ref: e.handle.Ref})
	go d.run(ctx, e, spec)
	return e.handle, nil
}

// run resolves the environment's token and runs its agent, reporting the
// environment running, failed or exited, unless it was terminated first.
func (d *Driver) run(ctx context.Context, e *environment, spec exec.EnvSpec) {
	token, err := d.o.Resolver.Resolve(ctx, spec.BootstrapCredential)
	if ctx.Err() != nil {
		return
	}
	if err != nil {
		d.end(e, booting, exec.Event{Kind: exec.Failed, Reason: "reading the acquisition token: " + err.Error()})
		return
	}
	d.mu.Lock()
	if e.state != booting {
		d.mu.Unlock()
		return
	}
	e.state = running
	d.emit(exec.Event{EnvID: e.handle.EnvID, Kind: exec.Running})
	d.mu.Unlock()

	res := d.o.Run(ctx, spec, token)
	if ctx.Err() != nil {
		return
	}
	d.o.Log.Info("agent exited", "env_id", spec.ID, "job_id", spec.JobID, "code", res.Code, "reason", res.Reason)
	d.end(e, running, exec.Event{Kind: exec.Exited, Code: res.Code, Reason: res.Reason})
}

// end reports ev for e if e is still in state from.
func (d *Driver) end(e *environment, from envState, ev exec.Event) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if e.state != from {
		return
	}
	e.state = ended
	ev.EnvID = e.handle.EnvID
	d.emit(ev)
}

// Terminate stops an environment's agent and reports it terminated. It
// succeeds for an environment terminated or unknown.
func (d *Driver) Terminate(id string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	e, ok := d.envs[id]
	if !ok || e.state == terminated {
		return
	}
	e.state = terminated
	e.cancel()
	d.emit(exec.Event{EnvID: id, Kind: exec.Terminated})
}

// Describe returns an environment's handle, or exec.ErrUnknown once it
// is terminated or when it never existed.
func (d *Driver) Describe(id string) (exec.Handle, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	e, ok := d.envs[id]
	if !ok || e.state == terminated {
		return exec.Handle{}, exec.ErrUnknown
	}
	return e.handle, nil
}

// emit queues ev; d.mu is held.
func (d *Driver) emit(ev exec.Event) {
	ev.At = d.o.Now()
	d.events = append(d.events, ev)
	close(d.more)
	d.more = make(chan struct{})
}

// Next takes up to limit queued events, waiting until there is one or ctx
// is done. Each event is taken once, by one caller.
func (d *Driver) Next(ctx context.Context, limit int) []exec.Event {
	for {
		d.mu.Lock()
		if n := min(len(d.events), limit); n > 0 {
			out := d.events[:n:n]
			d.events = d.events[n:]
			d.mu.Unlock()
			return out
		}
		more := d.more
		d.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil
		case <-more:
		}
	}
}

// requeue puts evs back at the front of the queue, in order.
func (d *Driver) requeue(evs []exec.Event) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.events = append(append([]exec.Event{}, evs...), d.events...)
	close(d.more)
	d.more = make(chan struct{})
}

// Close terminates every environment.
func (d *Driver) Close() {
	d.mu.Lock()
	ids := make([]string, 0, len(d.envs))
	for id := range d.envs {
		ids = append(ids, id)
	}
	d.mu.Unlock()
	for _, id := range ids {
		d.Terminate(id)
	}
}

// The control API's paths, under the driver's URL.
const (
	pathEnvironments = "/v1/environments"
	pathEvents       = "/v1/events"
	pathHealth       = "/healthz"
)

// Longest is how long a GET /v1/events waits for an event.
const Longest = 20 * time.Second

// capacityBody is a refusal for capacity.
type capacityBody struct {
	Retryable    bool   `json:"retryable"`
	RetryAfterMS int64  `json:"retry_after_ms"`
	Reason       string `json:"reason"`
}

// Handler serves the control API documented in the package doc.
func (d *Driver) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+pathHealth, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	mux.HandleFunc("POST "+pathEnvironments, func(w http.ResponseWriter, r *http.Request) {
		var spec exec.EnvSpec
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&spec); err != nil {
			http.Error(w, "synthetic: decoding the spec: "+err.Error(), http.StatusBadRequest)
			return
		}
		h, err := d.Provision(spec)
		var c *exec.CapacityError
		switch {
		case errors.As(err, &c):
			_ = writeJSON(w, http.StatusTooManyRequests, capacityBody{Retryable: c.Retryable, RetryAfterMS: c.RetryAfter.Milliseconds(), Reason: c.Reason})
		case err != nil:
			http.Error(w, err.Error(), http.StatusBadRequest)
		default:
			_ = writeJSON(w, http.StatusOK, h)
		}
	})
	mux.HandleFunc("GET "+pathEnvironments+"/{id}", func(w http.ResponseWriter, r *http.Request) {
		h, err := d.Describe(r.PathValue("id"))
		if err != nil {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}
		_ = writeJSON(w, http.StatusOK, h)
	})
	mux.HandleFunc("DELETE "+pathEnvironments+"/{id}", func(w http.ResponseWriter, r *http.Request) {
		d.Terminate(r.PathValue("id"))
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET "+pathEvents, func(w http.ResponseWriter, r *http.Request) {
		limit, err := strconv.Atoi(r.URL.Query().Get("limit"))
		if err != nil || limit < 1 {
			limit = 100
		}
		ctx, cancel := context.WithTimeout(r.Context(), Longest)
		defer cancel()
		evs := d.Next(ctx, limit)
		if evs == nil {
			evs = []exec.Event{}
		}
		if err := writeJSON(w, http.StatusOK, evs); err != nil {
			// The poller never got them: the next one takes them, first.
			d.requeue(evs)
			d.o.Log.Warn("requeued events a poller didn't receive", "events", len(evs), "error", err.Error())
		}
	})
	return mux
}

// writeJSON answers v, and returns an error when the answer couldn't be
// written whole.
func writeJSON(w http.ResponseWriter, status int, v any) error {
	body, err := json.Marshal(v)
	if err != nil {
		http.Error(w, "synthetic: encoding the answer: "+err.Error(), http.StatusInternalServerError)
		return err
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, err = w.Write(body)
	return err
}
