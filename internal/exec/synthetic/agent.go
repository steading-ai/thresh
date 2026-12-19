package synthetic

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"math/rand/v2"
	"net/http"
	"net/url"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Version is the agent version a synthetic agent registers as.
const Version = "0.0.0-synthetic"

// ExitRefused is the exit status of an agent whose job acquisition was
// rejected: a registration refused with 422 and the eligibility message,
// or an acquire refused with 422, as the real agent's in acquire-job mode
// (docs/specs/006-job-acquisition.md).
const ExitRefused = 27

// notEligible is the message of the registration refusal that rejects
// the job's acquisition (docs/specs/003-agent-lifecycle.md).
const notEligible = "Job is not eligible for job acquisition registration"

// Agent is one synthetic agent in acquire-job mode: it acquires its
// environment's one job and runs the behaviour the job's command selects.
type Agent struct {
	// Endpoint is the edge's /v3 URL.
	Endpoint string
	// Token is the environment's acquisition token.
	Token string
	// JobID is the job to acquire, and Queue the agent's queue.
	JobID, Queue string
	// Name is the name it registers with.
	Name string
	// Client sends its requests; http.DefaultClient when nil.
	Client *http.Client
	// Log receives its own records, never a token or a log's content.
	Log *slog.Logger
	// Observe, when set, is called with every answer the agent receives,
	// in the order it receives them.
	Observe func(Exchange)
	// Wait waits d or until ctx is done, between attempts and between
	// ticks; a timer when nil. Specs shorten it.
	Wait func(ctx context.Context, d time.Duration) error
	// Now is the clock; time.Now when nil.
	Now func() time.Time

	accessToken string
	reg         registration
}

// Exchange is one request the agent sent and the answer it got.
type Exchange struct {
	// Op is the operation's ID in docs/specs/coverage-manifest.yaml.
	Op      string
	Attempt int
	// Status is the response's status, or 0 when the request failed
	// without one.
	Status int
	Err    error
	// Sent is when the request was sent, and Took how long its answer
	// took, on the wall clock whatever Now is, since a request takes
	// real time.
	Sent time.Time
	Took time.Duration
}

// Result is how the agent's run ended: the exit status of the
// environment's entry point.
type Result struct {
	Code   int
	Reason string
}

// registration is the part of the register response the agent uses.
type registration struct {
	ID                string `json:"id"`
	Name              string `json:"name"`
	AccessToken       string `json:"access_token"`
	Endpoint          string `json:"endpoint"`
	PingInterval      int    `json:"ping_interval"`
	JobStatusInterval int    `json:"job_status_interval"`
	HeartbeatInterval int    `json:"heartbeat_interval"`
}

// job is the part of the acquired job payload the agent uses.
type job struct {
	ID                    string            `json:"id"`
	Token                 string            `json:"token"`
	Env                   map[string]string `json:"env"`
	ChunksMaxSizeBytes    uint64            `json:"chunks_max_size_bytes"`
	ChunksIntervalSeconds int               `json:"chunks_interval_seconds"`
}

func (a *Agent) client() *http.Client {
	if a.Client != nil {
		return a.Client
	}
	return http.DefaultClient
}

func (a *Agent) now() time.Time {
	if a.Now != nil {
		return a.Now()
	}
	return time.Now()
}

func (a *Agent) log() *slog.Logger {
	if a.Log != nil {
		return a.Log
	}
	return slog.New(slog.DiscardHandler)
}

func (a *Agent) wait(ctx context.Context, d time.Duration) error {
	if a.Wait != nil {
		return a.Wait(ctx, d)
	}
	t := time.NewTimer(max(d, 0))
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// Run runs the acquire-job sequence of docs/specs/003-agent-lifecycle.md
// until the agent exits or ctx is done, as when its environment is
// terminated.
func (a *Agent) Run(ctx context.Context) Result {
	if err := a.register(ctx); err != nil {
		return a.ended(err)
	}
	if _, err := a.call(ctx, "agent.connect", connectPolicy, a.request(http.MethodPost, "/connect", a.accessToken, nil)); err != nil {
		return a.ended(err)
	}
	beats, stopBeats := context.WithCancel(ctx)
	defer stopBeats()
	var lost atomicErr
	go a.heartbeats(beats, &lost)

	j, b, err := a.acquire(ctx)
	switch {
	case rejected(err, "job.acquire"):
		a.disconnect(ctx)
		return a.ended(err)
	case errors.Is(err, errRefused):
		// Another refusal leaves the agent to ping, and it exits 0
		// (docs/specs/006-job-acquisition.md).
		if err := a.pingUntilReleased(ctx); err != nil {
			return a.ended(err)
		}
		a.disconnect(ctx)
		return Result{Reason: err.Error()}
	case err != nil:
		return a.ended(err)
	}
	if b.Kind == CrashAfter && b.Phase == AfterAcquire {
		return crashed(AfterAcquire)
	}
	if err := a.start(ctx, j); err != nil {
		if errors.Is(err, errRefused) {
			// A start refused for good drops the job without finishing it,
			// and the agent exits with the error
			// (docs/specs/007-job-execution-lifecycle.md "Failure
			// consequence").
			a.disconnect(ctx)
		}
		return a.ended(err)
	}
	switch {
	case b.Kind == CrashAfter && b.Phase == AfterStart:
		return crashed(AfterStart)
	case b.Kind == StallHeartbeat:
		stopBeats()
		<-ctx.Done()
		return a.ended(ctx.Err())
	}
	exit, err := a.runJob(ctx, j, b, &lost)
	if err != nil {
		return a.ended(err)
	}
	if b.Kind == CrashAfter && b.Phase == AfterFinish {
		return crashed(AfterFinish)
	}
	// Stopped while it pings, as an environment terminated on its job's
	// finish stops it, the agent still disconnects, as a real agent's
	// graceful stop does.
	if err := a.pingUntilReleased(ctx); err != nil && ctx.Err() == nil {
		return a.ended(err)
	}
	stopBeats()
	a.disconnect(ctx)
	// The agent exits with its job's exit status
	// (docs/specs/007-job-execution-lifecycle.md "Failure consequence").
	return Result{Code: exit}
}

func crashed(p Phase) Result {
	return Result{Code: 1, Reason: "synthetic crash after " + string(p)}
}

// errRefused is a request the edge refused for good with a 4xx.
var errRefused = errors.New("synthetic: refused")

// refusal is a request the edge refused for good: errRefused, with the
// status and the error message it answered.
type refusal struct {
	op      string
	status  int
	message string
}

func (r *refusal) Error() string {
	return fmt.Sprintf("%v: %s answered %d %s", errRefused, r.op, r.status, r.message)
}

func (r *refusal) Is(target error) bool { return target == errRefused }

// rejected reports whether err is op's refusal that rejects the job's
// acquisition, which the agent exits 27 for.
func rejected(err error, op string) bool {
	var r *refusal
	if !errors.As(err, &r) || r.op != op || r.status != http.StatusUnprocessableEntity {
		return false
	}
	return op == "job.acquire" || r.message == notEligible
}

// ended is the result of a run stopped by err.
func (a *Agent) ended(err error) Result {
	if rejected(err, "agent.register") || rejected(err, "job.acquire") {
		return Result{Code: ExitRefused, Reason: err.Error()}
	}
	return Result{Code: 1, Reason: err.Error()}
}

func (a *Agent) register(ctx context.Context) error {
	body, err := json.Marshal(map[string]any{
		"name": a.Name, "hostname": a.Name, "os": "synthetic", "arch": runtime.GOARCH,
		"script_eval_enabled": false, "ignore_in_dispatches": true, "version": Version, "build": "x",
		"meta_data": []string{"queue=" + a.Queue}, "features": []string{"acquire-job"},
	})
	if err != nil {
		return err
	}
	resp, err := a.call(ctx, "agent.register", registerPolicy, a.request(http.MethodPost, "/register", a.Token, body))
	if err != nil {
		return err
	}
	if err := json.Unmarshal(resp.body, &a.reg); err != nil {
		return fmt.Errorf("synthetic: decoding the registration: %w", err)
	}
	if a.reg.AccessToken == "" || a.reg.PingInterval <= 0 || a.reg.JobStatusInterval <= 0 || a.reg.HeartbeatInterval <= 0 {
		// The real agent crashes on these (003 "Register response").
		return errors.New("synthetic: the registration lacks an access token or a positive interval")
	}
	a.accessToken = a.reg.AccessToken
	if a.reg.Endpoint != "" {
		a.Endpoint = a.reg.Endpoint
	}
	return nil
}

// heartbeats sends a heartbeat every heartbeat_interval until ctx is
// done. A heartbeat refused for good records the error in lost and stops,
// as the agent's forced stop does.
func (a *Agent) heartbeats(ctx context.Context, lost *atomicErr) {
	every := time.Duration(a.reg.HeartbeatInterval) * time.Second
	for {
		if a.wait(ctx, every) != nil {
			return
		}
		body, _ := json.Marshal(map[string]string{"sent_at": a.now().Format(time.RFC3339Nano)})
		_, err := a.call(ctx, "agent.heartbeat", heartbeatPolicy, a.request(http.MethodPost, "/heartbeat", a.accessToken, body))
		if errors.Is(err, errRefused) {
			// Not wrapped: a lost heartbeat isn't a refused registration.
			lost.set(fmt.Errorf("synthetic: the heartbeat is unrecoverable: %v", err))
			return
		}
	}
}

func (a *Agent) acquire(ctx context.Context) (job, Behaviour, error) {
	acquire := func(attempt int) (*http.Request, error) {
		r, err := a.request(http.MethodPut, "/jobs/"+url.PathEscape(a.JobID)+"/acquire", a.accessToken, nil)(attempt)
		if err == nil {
			r.Header.Set("X-Buildkite-Lock-Acquire-Job", "1")
			r.Header.Set("X-Buildkite-Backoff-Sequence", strconv.Itoa(attempt-1))
		}
		return r, err
	}
	resp, err := a.call(ctx, "job.acquire", acquirePolicy, acquire)
	if err != nil {
		return job{}, Behaviour{}, err
	}
	var j job
	if err := json.Unmarshal(resp.body, &j); err != nil {
		return job{}, Behaviour{}, fmt.Errorf("synthetic: decoding the job: %w", err)
	}
	b, err := Select(j.Env["BUILDKITE_COMMAND"])
	if err != nil {
		a.log().Warn("running an unknown behaviour as a failure", "job_id", a.JobID, "error", err.Error())
		b = Behaviour{Kind: Fail, Exit: 1}
	}
	b = b.Attempt(j.Env["BUILDKITE_RETRY_COUNT"])
	if b.Kind == SlowAcquire {
		if err := a.wait(ctx, b.Delay); err != nil {
			return job{}, Behaviour{}, err
		}
		if resp, err = a.call(ctx, "job.acquire", acquirePolicy, acquire); err != nil {
			return job{}, Behaviour{}, err
		}
		if err := json.Unmarshal(resp.body, &j); err != nil {
			return job{}, Behaviour{}, fmt.Errorf("synthetic: decoding the job: %w", err)
		}
	}
	if j.ID != a.JobID || j.Token == "" || j.ChunksMaxSizeBytes == 0 {
		return job{}, Behaviour{}, fmt.Errorf("synthetic: the acquired job %q has no token or no chunk size", j.ID)
	}
	return j, b, nil
}

func (a *Agent) start(ctx context.Context, j job) error {
	body, _ := json.Marshal(map[string]string{"started_at": a.now().UTC().Format(time.RFC3339Nano)})
	_, err := a.call(ctx, "job.start", startPolicy, a.request(http.MethodPut, "/jobs/"+url.PathEscape(j.ID)+"/start", j.Token, body))
	return err
}

// runJob logs for the behaviour's duration while polling the job's
// state, then flushes the log and finishes the job.
func (a *Agent) runJob(ctx context.Context, j job, b Behaviour, lost *atomicErr) (int, error) {
	code := b.Exit
	exit, signal, reason := strconv.Itoa(b.Exit), "", ""
	cancelled := make(chan string, 1)
	polls, stopPolls := context.WithCancel(ctx)
	defer stopPolls()
	go a.pollState(polls, j, cancelled)

	logs := &streamer{agent: a, job: j}
	total := int64(math.Round(b.Duration.Seconds() * float64(b.BytesPerSecond)))
	every := time.Duration(max(j.ChunksIntervalSeconds, 1)) * time.Second
	began := a.now()
run:
	for {
		remaining := b.Duration - a.now().Sub(began)
		if remaining <= 0 {
			break
		}
		tick, stop := context.WithTimeout(ctx, min(every, remaining))
		select {
		case why := <-cancelled:
			stop()
			code, exit, signal, reason = -1, "-1", "SIGTERM", why
			break run
		case <-tick.Done():
		}
		stop()
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}
		if err := lost.get(); err != nil {
			return 0, err
		}
		logs.upTo(ctx, min(total, int64(a.now().Sub(began).Seconds()*float64(b.BytesPerSecond))))
	}
	stopPolls()
	if reason == "" {
		logs.upTo(ctx, total)
	}
	body, _ := json.Marshal(finishBody{
		ExitStatus: exit, Signal: signal, SignalReason: reason,
		FinishedAt: a.now().UTC().Format(time.RFC3339Nano), ChunksFailedCount: logs.failed,
	})
	finish := a.request(http.MethodPut, "/jobs/"+url.PathEscape(j.ID)+"/finish", j.Token, body)
	if _, err := a.call(ctx, "job.finish", finishPolicy, finish); err != nil {
		return 0, err
	}
	if b.Kind == DuplicateFinish {
		if _, err := a.call(ctx, "job.finish", finishPolicy, finish); err != nil {
			return 0, err
		}
	}
	return code, nil
}

// finishBody is job.finish's request (docs/specs/007-job-execution-lifecycle.md
// "Finish request").
type finishBody struct {
	ExitStatus        string `json:"exit_status"`
	Signal            string `json:"signal,omitempty"`
	SignalReason      string `json:"signal_reason,omitempty"`
	FinishedAt        string `json:"finished_at"`
	ChunksFailedCount int    `json:"chunks_failed_count"`
}

// pollState polls job.state every job_status_interval and sends the
// signal reason to cancelled once the job is to stop
// (docs/specs/007-job-execution-lifecycle.md "Cancellation").
func (a *Agent) pollState(ctx context.Context, j job, cancelled chan<- string) {
	every := time.Duration(a.reg.JobStatusInterval) * time.Second
	for {
		if a.wait(ctx, every+jitter(every)) != nil {
			return
		}
		resp, err := a.once(ctx, "job.state", a.request(http.MethodGet, "/jobs/"+url.PathEscape(j.ID), j.Token, nil))
		if err != nil {
			continue
		}
		if resp.status == http.StatusUnauthorized {
			cancelled <- "cancel"
			return
		}
		var s struct {
			State string `json:"state"`
		}
		if resp.status/100 != 2 || json.Unmarshal(resp.body, &s) != nil {
			continue
		}
		switch s.State {
		case "canceling", "canceled", "timing_out", "timed_out":
			cancelled <- "cancel"
			return
		}
	}
}

// pingUntilReleased pings until the answer is anything but pause, as an
// acquire-job agent does after its job (docs/specs/004-dispatch-polling.md
// "Actions"). Its first ping is at once.
func (a *Agent) pingUntilReleased(ctx context.Context) error {
	every := time.Duration(a.reg.PingInterval) * time.Second
	for {
		resp, err := a.once(ctx, "dispatch.ping", a.request(http.MethodGet, "/ping", a.accessToken, nil))
		if err == nil && resp.status/100 == 2 {
			var p struct {
				Action string `json:"action"`
			}
			if json.Unmarshal(resp.body, &p) == nil && p.Action != "pause" {
				return nil
			}
		}
		if err := a.wait(ctx, every+jitter(every)); err != nil {
			return err
		}
	}
}

// disconnect is the agent's last call. A real agent stopped gracefully,
// as its instance's shutdown stops it, still disconnects
// (docs/specs/003-agent-lifecycle.md "Graceful shutdown"), so the call
// outlives ctx, within disconnectPolicy's deadline: an environment
// terminated as its job finishes doesn't cut it off.
func (a *Agent) disconnect(ctx context.Context) {
	_, _ = a.call(context.WithoutCancel(ctx), "agent.disconnect", disconnectPolicy, a.request(http.MethodPost, "/disconnect", a.accessToken, nil))
}

// streamer uploads a job's log in chunks of at most chunks_max_size_bytes,
// with sequence from 1 and contiguous offsets (docs/specs/008-job-logs.md
// "logs.chunk.upload").
type streamer struct {
	agent    *Agent
	job      job
	log      lines
	sent     int64
	sequence uint64
	failed   int
}

// upTo uploads the log's bytes from what is sent up to n.
func (s *streamer) upTo(ctx context.Context, n int64) {
	for s.sent < n {
		size := min(n-s.sent, int64(s.job.ChunksMaxSizeBytes))
		if s.log.job == "" {
			s.log.job = s.job.ID
		}
		data := s.log.next(int(size))
		s.sequence++
		path := fmt.Sprintf("/jobs/%s/chunks?sequence=%d&offset=%d&size=%d", url.PathEscape(s.job.ID), s.sequence, s.sent, size)
		upload := func(attempt int) (*http.Request, error) {
			var gz bytes.Buffer
			w := gzip.NewWriter(&gz)
			if _, err := w.Write(data); err != nil {
				return nil, err
			}
			if err := w.Close(); err != nil {
				return nil, err
			}
			r, err := s.agent.request(http.MethodPost, path, s.job.Token, gz.Bytes())(attempt)
			if err == nil {
				r.Header.Set("Content-Type", "text/plain")
				r.Header.Set("Content-Encoding", "gzip")
			}
			return r, err
		}
		if _, err := s.agent.call(ctx, "logs.chunk.upload", chunkPolicy, upload); err != nil {
			if ctx.Err() != nil {
				return
			}
			s.failed++
		}
		s.sent += size
	}
}

// Log is the first n bytes of the log a synthetic agent writes for jobID:
// numbered lines, so a stored log can be checked byte for byte.
func Log(jobID string, n int64) []byte {
	l := lines{job: jobID}
	return l.next(int(n))
}

// lines generates a job's log in order.
type lines struct {
	job     string
	line    int
	pending []byte
}

// next returns the log's next n bytes.
func (l *lines) next(n int) []byte {
	for len(l.pending) < n {
		l.line++
		l.pending = fmt.Appendf(l.pending, "synthetic job %s line %d\n", l.job, l.line)
	}
	out := l.pending[:n:n]
	l.pending = l.pending[n:]
	return out
}

// response is one answer.
type response struct {
	status int
	body   []byte
	header http.Header
}

// request returns a builder of the agent's request with method, path,
// credential and body.
func (a *Agent) request(method, path, token string, body []byte) func(int) (*http.Request, error) {
	return func(int) (*http.Request, error) {
		var rd io.Reader
		if body != nil {
			rd = bytes.NewReader(body)
		}
		r, err := http.NewRequest(method, strings.TrimSuffix(a.Endpoint, "/")+path, rd)
		if err != nil {
			return nil, err
		}
		r.Header.Set("User-Agent", "buildkite-agent/"+Version+" (synthetic)")
		r.Header.Set("Authorization", "Token "+token)
		if body != nil {
			r.Header.Set("Content-Type", "application/json")
		}
		return r, nil
	}
}

// once sends one request with no retry.
func (a *Agent) once(ctx context.Context, op string, build func(int) (*http.Request, error)) (response, error) {
	r, err := build(1)
	if err != nil {
		return response{}, err
	}
	sent := time.Now()
	resp, err := a.send(ctx, r)
	a.observe(Exchange{Op: op, Attempt: 1, Status: resp.status, Err: err, Sent: sent, Took: time.Since(sent)})
	return resp, err
}

func (a *Agent) send(ctx context.Context, r *http.Request) (response, error) {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	res, err := a.client().Do(r.WithContext(ctx))
	if err != nil {
		return response{}, err
	}
	defer func() { _ = res.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(res.Body, 16<<20))
	return response{status: res.StatusCode, body: body, header: res.Header}, err
}

func (a *Agent) observe(e Exchange) {
	if a.Observe != nil {
		a.Observe(e)
	}
}

// call sends a request under p until it succeeds, is refused for good,
// or p's attempts or deadline run out.
func (a *Agent) call(ctx context.Context, op string, p policy, build func(int) (*http.Request, error)) (response, error) {
	if p.deadline > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, p.deadline)
		defer cancel()
	}
	for attempt := 1; ; attempt++ {
		r, err := build(attempt)
		if err != nil {
			return response{}, err
		}
		sent := time.Now()
		resp, err := a.send(ctx, r)
		a.observe(Exchange{Op: op, Attempt: attempt, Status: resp.status, Err: err, Sent: sent, Took: time.Since(sent)})
		switch {
		case ctx.Err() != nil:
			return response{}, fmt.Errorf("synthetic: %s: %w", op, ctx.Err())
		case err == nil && resp.status/100 == 2:
			return resp, nil
		case err == nil && !p.retry(resp.status):
			var e struct {
				Message string `json:"message"`
			}
			_ = json.Unmarshal(resp.body, &e)
			return resp, &refusal{op: op, status: resp.status, message: e.Message}
		case p.attempts > 0 && attempt >= p.attempts:
			if err != nil {
				return resp, fmt.Errorf("synthetic: %s: %w", op, err)
			}
			return resp, fmt.Errorf("synthetic: %s answered %d %d times", op, resp.status, attempt)
		}
		d := p.delay(attempt)
		if err == nil && p.retryAfter != nil && p.retryAfter(resp.status) {
			if after, ok := retryAfter(resp.header); ok && p.addRetryAfter {
				if after > 0 {
					d += after
				}
			} else if ok {
				d = after
			}
		}
		a.log().Debug("retrying", "op", op, "attempt", attempt, "status", resp.status, "delay", d.String())
		if err := a.wait(ctx, d); err != nil {
			return response{}, fmt.Errorf("synthetic: %s: %w", op, err)
		}
	}
}

// retryAfter reads Retry-After as the agent does: a number of seconds
// (docs/specs/006-job-acquisition.md "Retry-After").
func retryAfter(h http.Header) (time.Duration, bool) {
	v := h.Get("Retry-After")
	if v == "" {
		return 0, false
	}
	d, err := time.ParseDuration(v + "s")
	if err != nil || d < 0 {
		return 0, false
	}
	return d, true
}

// policy is how one operation retries
// (docs/specs/014-error-handling-and-reliability.md, the retry matrix).
type policy struct {
	// attempts bounds the attempts; zero is unbounded.
	attempts int
	// deadline bounds the call; zero is none.
	deadline time.Duration
	// delay is the wait after k failed attempts.
	delay func(k int) time.Duration
	// retry reports whether a status is retried.
	retry func(status int) bool
	// retryAfter reports whether a status's Retry-After replaces delay,
	// or, with addRetryAfter, is added to it.
	retryAfter    func(status int) bool
	addRetryAfter bool
}

func constant(d time.Duration) func(int) time.Duration {
	return func(int) time.Duration { return d }
}

// exponential is roko's Exponential(2s): 2^(k-1) seconds after k
// failures, so the first wait is a second.
func exponential(k int) time.Duration { return time.Duration(1<<min(k-1, 10)) * time.Second }

// subsecond is roko's ExponentialSubsecond(2s) with its jitter in [0, 1s).
func subsecond(k int) time.Duration {
	ms := math.Pow(2000, float64(k-1)/16+1)
	return time.Duration(ms)*time.Millisecond + jitter(time.Second)
}

func jitter(d time.Duration) time.Duration {
	if d <= 0 {
		return 0
	}
	return rand.N(d)
}

func all(int) bool { return true }

// general is the matrix's class G: 429 and 5xx are retried, any other
// status is final.
func general(status int) bool { return status == http.StatusTooManyRequests || status >= 500 }

var (
	registerPolicy = policy{deadline: 5 * time.Minute, retry: general, retryAfter: general, addRetryAfter: true, delay: func(k int) time.Duration {
		limit := min(2*time.Second<<min(k-1, 4), 30*time.Second)
		return limit/2 + jitter(limit/2)
	}}
	connectPolicy    = policy{attempts: 10, delay: constant(5 * time.Second), retry: all}
	heartbeatPolicy  = policy{attempts: 10, delay: constant(5 * time.Second), retry: general}
	disconnectPolicy = policy{attempts: 4, deadline: 10 * time.Second, delay: constant(time.Second), retry: all}
	acquirePolicy    = policy{
		attempts: 7, deadline: 330 * time.Second,
		retry:      func(s int) bool { return s == http.StatusLocked || general(s) },
		retryAfter: func(s int) bool { return s == http.StatusLocked || general(s) },
		delay:      func(k int) time.Duration { return max(exponential(k)-time.Second+jitter(6*time.Second), 0) },
	}
	startPolicy  = policy{attempts: 7, delay: exponential, retry: general}
	finishPolicy = policy{attempts: 12, delay: subsecond, retry: general}
	// chunkPolicy gives up at once on any 4xx, 429 included
	// (docs/specs/008-job-logs.md "Retry and failure").
	chunkPolicy = policy{attempts: 12, delay: subsecond, retry: func(s int) bool { return s < 400 || s >= 500 }}
)

// atomicErr is an error set once by one goroutine and read by another.
type atomicErr struct {
	mu  sync.Mutex
	err error
}

func (e *atomicErr) set(err error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.err == nil {
		e.err = err
	}
}

func (e *atomicErr) get() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.err
}
