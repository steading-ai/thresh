package synthetic_test

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/exec/synthetic"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// edge stands in for the agent edge: it answers each operation as the
// protocol does and records what it received.
type edge struct {
	mu      sync.Mutex
	ops     []string
	command string
	state   string
	locked  int // acquires answered 423 before one succeeds
	refuse  int // the status every acquire is answered with, when set
	// refuseRegister and refuseStart, when set, answer every register
	// and start with their status and message.
	refuseRegister, refuseStart refusal
	// attempts are the chunk uploads' sequence, offset and size, in the
	// order they arrived, retries included.
	attempts []chunk
	failOnce map[uint64]int
	chunks   map[uint64][]byte
	headers  []http.Header
	finishes []map[string]any
	pings    []string // the ping answers' actions, in order
	// beats counts heartbeats, which ops leaves out: they run on their own
	// ticks, between any two other requests.
	beats int
}

type refusal struct {
	status  int
	message string
}

func (r refusal) write(w http.ResponseWriter) bool {
	if r.status == 0 {
		return false
	}
	w.WriteHeader(r.status)
	_ = json.NewEncoder(w).Encode(map[string]string{"message": r.message})
	return true
}

type chunk struct{ sequence, offset, size string }

func newEdge(command string) *edge {
	return &edge{command: command, state: "running", failOnce: map[uint64]int{}, chunks: map[uint64][]byte{}}
}

func (e *edge) record(op string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.ops = append(e.ops, op)
}

func (e *edge) seen() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string{}, e.ops...)
}

func (e *edge) handler() http.Handler {
	mux := http.NewServeMux()
	ok := func(op string) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) { e.record(op); _, _ = io.WriteString(w, "{}") }
	}
	token := func(r *http.Request, want string) bool { return r.Header.Get("Authorization") == "Token "+want }
	mux.HandleFunc("POST /v3/register", func(w http.ResponseWriter, r *http.Request) {
		e.record("agent.register")
		Expect(token(r, "acquisition")).To(BeTrue())
		e.mu.Lock()
		refused := e.refuseRegister
		e.mu.Unlock()
		if refused.write(w) {
			return
		}
		var body map[string]any
		Expect(json.NewDecoder(r.Body).Decode(&body)).To(Succeed())
		Expect(body).To(HaveKeyWithValue("ignore_in_dispatches", true))
		_, _ = io.WriteString(w, `{"id":"A","name":"a","access_token":"access","ping_interval":1,"job_status_interval":1,"heartbeat_interval":1}`)
	})
	mux.HandleFunc("POST /v3/connect", ok("agent.connect"))
	mux.HandleFunc("POST /v3/heartbeat", func(w http.ResponseWriter, r *http.Request) {
		Expect(token(r, "access")).To(BeTrue())
		e.mu.Lock()
		e.beats++
		e.mu.Unlock()
		_, _ = io.WriteString(w, "{}")
	})
	mux.HandleFunc("POST /v3/disconnect", ok("agent.disconnect"))
	mux.HandleFunc("PUT /v3/jobs/J/acquire", func(w http.ResponseWriter, r *http.Request) {
		e.record("job.acquire")
		Expect(token(r, "access")).To(BeTrue())
		Expect(r.Header.Get("X-Buildkite-Lock-Acquire-Job")).To(Equal("1"))
		e.mu.Lock()
		locked, refuse := e.locked, e.refuse
		if locked > 0 {
			e.locked--
		}
		e.mu.Unlock()
		switch {
		case refuse != 0:
			w.WriteHeader(refuse)
		case locked > 0:
			w.Header().Set("Retry-After", "0")
			w.WriteHeader(http.StatusLocked)
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id": "J", "token": "job", "env": map[string]string{"BUILDKITE_COMMAND": e.command},
				"chunks_max_size_bytes": 64, "chunks_interval_seconds": 1,
			})
		}
	})
	mux.HandleFunc("PUT /v3/jobs/J/start", func(w http.ResponseWriter, r *http.Request) {
		e.record("job.start")
		Expect(token(r, "job")).To(BeTrue())
		e.mu.Lock()
		refused := e.refuseStart
		e.mu.Unlock()
		if refused.write(w) {
			return
		}
		_, _ = io.WriteString(w, "{}")
	})
	mux.HandleFunc("GET /v3/jobs/J", func(w http.ResponseWriter, _ *http.Request) {
		e.mu.Lock()
		defer e.mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]string{"state": e.state})
	})
	mux.HandleFunc("POST /v3/jobs/J/chunks", func(w http.ResponseWriter, r *http.Request) {
		e.record("logs.chunk.upload")
		q := r.URL.Query()
		offset, _ := strconv.ParseUint(q.Get("offset"), 10, 64)
		size, _ := strconv.Atoi(q.Get("size"))
		e.mu.Lock()
		defer e.mu.Unlock()
		e.headers = append(e.headers, r.Header.Clone())
		e.attempts = append(e.attempts, chunk{sequence: q.Get("sequence"), offset: q.Get("offset"), size: q.Get("size")})
		if n := e.failOnce[offset]; n != 0 {
			delete(e.failOnce, offset)
			w.WriteHeader(n)
			return
		}
		zr, err := gzip.NewReader(r.Body)
		Expect(err).NotTo(HaveOccurred())
		data, err := io.ReadAll(zr)
		Expect(err).NotTo(HaveOccurred())
		Expect(data).To(HaveLen(size))
		e.chunks[offset] = data
		w.WriteHeader(http.StatusCreated)
	})
	mux.HandleFunc("PUT /v3/jobs/J/finish", func(w http.ResponseWriter, r *http.Request) {
		e.record("job.finish")
		var body map[string]any
		Expect(json.NewDecoder(r.Body).Decode(&body)).To(Succeed())
		e.mu.Lock()
		e.finishes = append(e.finishes, body)
		e.mu.Unlock()
		_, _ = io.WriteString(w, "{}")
	})
	mux.HandleFunc("GET /v3/ping", func(w http.ResponseWriter, _ *http.Request) {
		e.record("dispatch.ping")
		e.mu.Lock()
		action := ""
		if len(e.pings) > 0 {
			action, e.pings = e.pings[0], e.pings[1:]
		}
		e.mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]string{"action": action})
	})
	return mux
}

// log is what the edge stored, in offset order, and whether it is
// contiguous.
func (e *edge) log() ([]byte, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	var out []byte
	for len(e.chunks) > 0 {
		c, ok := e.chunks[uint64(len(out))]
		if !ok {
			return out, false
		}
		delete(e.chunks, uint64(len(out)))
		out = append(out, c...)
	}
	return out, true
}

var _ = Describe("Synthetic agent", Label(testsupport.Unit, testsupport.Req(36)), func() {
	var (
		e   *edge
		srv *httptest.Server
	)

	// run runs an agent against the edge, with every wait a thousandth
	// as long.
	run := func(ctx context.Context, command string) synthetic.Result {
		e.command = command
		a := &synthetic.Agent{
			Endpoint: srv.URL + "/v3", Token: "acquisition", JobID: "J", Queue: "synthetic", Name: "agent",
			Wait: func(ctx context.Context, d time.Duration) error {
				t := time.NewTimer(d / 1000)
				defer t.Stop()
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-t.C:
					return nil
				}
			},
		}
		return a.Run(ctx)
	}

	BeforeEach(func() {
		e = newEdge("")
		srv = httptest.NewServer(e.handler())
		DeferCleanup(srv.Close)
	})

	It("runs the acquire-job sequence and uploads its whole log in order", Label(
		testsupport.Op("agent.register"), testsupport.Op("job.acquire"), testsupport.Op("job.start"),
		testsupport.Op("logs.chunk.upload"), testsupport.Op("job.finish"), testsupport.Op("dispatch.ping"), testsupport.Op("agent.disconnect"),
	), func(ctx SpecContext) {
		Expect(run(ctx, "synthetic:normal:300ms:1kbps")).To(Equal(synthetic.Result{}))
		ops := e.seen()
		Expect(ops[:4]).To(Equal([]string{"agent.register", "agent.connect", "job.acquire", "job.start"}))
		Expect(ops).To(ContainElement("logs.chunk.upload"))
		Expect(ops[len(ops)-3:]).To(Equal([]string{"job.finish", "dispatch.ping", "agent.disconnect"}))
		log, contiguous := e.log()
		Expect(contiguous).To(BeTrue())
		Expect(log).To(Equal(synthetic.Log("J", 300)))
		Expect(e.finishes).To(ConsistOf(HaveKeyWithValue("exit_status", "0")))
		for _, h := range e.headers {
			Expect(h.Get("Content-Encoding")).To(Equal("gzip"))
			Expect(h.Get("Content-Type")).To(Equal("text/plain"))
		}
	})

	It("reports each answer it receives with when it sent the request and how long the answer took", Label(testsupport.Op("agent.register")), func(ctx SpecContext) {
		var (
			mu   sync.Mutex
			seen []synthetic.Exchange
		)
		before := time.Now()
		a := &synthetic.Agent{
			Endpoint: srv.URL + "/v3", Token: "acquisition", JobID: "J", Queue: "synthetic", Name: "agent",
			Observe: func(x synthetic.Exchange) {
				mu.Lock()
				defer mu.Unlock()
				seen = append(seen, x)
			},
		}
		e.command = "synthetic:normal:0s"
		Expect(a.Run(ctx)).To(Equal(synthetic.Result{}))
		mu.Lock()
		defer mu.Unlock()
		Expect(seen).NotTo(BeEmpty())
		Expect(seen[0]).To(And(HaveField("Op", "agent.register"), HaveField("Status", http.StatusOK)))
		for _, x := range seen {
			Expect(x.Sent).To(BeTemporally(">=", before), x.Op)
			Expect(x.Took).To(BeNumerically(">", 0), x.Op)
		}
	})

	It("waits out 423 answers as Retry-After says, then acquires", Label(testsupport.Op("job.acquire")), func(ctx SpecContext) {
		e.locked = 3
		Expect(run(ctx, "synthetic:normal:0s")).To(Equal(synthetic.Result{}))
		acquires := 0
		for _, op := range e.seen() {
			if op == "job.acquire" {
				acquires++
			}
		}
		Expect(acquires).To(Equal(4))
	})

	It("exits 27 after disconnecting when its acquire is refused", Label(testsupport.Op("job.acquire")), func(ctx SpecContext) {
		e.refuse = http.StatusUnprocessableEntity
		Expect(run(ctx, "synthetic:normal").Code).To(Equal(synthetic.ExitRefused))
		Expect(e.seen()).To(Equal([]string{"agent.register", "agent.connect", "job.acquire", "agent.disconnect"}))
	})

	It("exits 27 when its registration is rejected as not eligible, and 1 when it is refused otherwise", Label(testsupport.Op("agent.register")), func(ctx SpecContext) {
		e.refuseRegister = refusal{http.StatusUnprocessableEntity, "Job is not eligible for job acquisition registration"}
		Expect(run(ctx, "synthetic:normal").Code).To(Equal(synthetic.ExitRefused))
		e.refuseRegister = refusal{http.StatusUnprocessableEntity, "Something else"}
		Expect(run(ctx, "synthetic:normal").Code).To(Equal(1))
		e.refuseRegister = refusal{http.StatusUnauthorized, "Unauthorized"}
		Expect(run(ctx, "synthetic:normal").Code).To(Equal(1))
		Expect(e.seen()).To(Equal([]string{"agent.register", "agent.register", "agent.register"}), "no connect after a refusal")
	})

	It("pings, disconnects and exits 0 when its acquire is refused other than with 422", Label(testsupport.Op("job.acquire")), func(ctx SpecContext) {
		e.refuse = http.StatusForbidden
		Expect(run(ctx, "synthetic:normal").Code).To(BeZero())
		Expect(e.seen()).To(Equal([]string{"agent.register", "agent.connect", "job.acquire", "dispatch.ping", "agent.disconnect"}))
	})

	It("drops a job whose start is refused, without finishing it, and exits 1", Label(testsupport.Op("job.start")), func(ctx SpecContext) {
		e.refuseStart = refusal{http.StatusUnprocessableEntity, "Job is not startable"}
		Expect(run(ctx, "synthetic:normal").Code).To(Equal(1))
		Expect(e.seen()).To(Equal([]string{"agent.register", "agent.connect", "job.acquire", "job.start", "agent.disconnect"}))
	})

	It("numbers its chunks from 1 with contiguous offsets, and repeats a retried chunk's sequence, offset and size", Label(testsupport.Op("logs.chunk.upload")), func(ctx SpecContext) {
		e.failOnce[64] = http.StatusInternalServerError
		Expect(run(ctx, "synthetic:normal:300ms:1kbps")).To(Equal(synthetic.Result{}))
		Expect(len(e.attempts)).To(BeNumerically(">=", 4))
		retried := slices.IndexFunc(e.attempts, func(c chunk) bool { return c.offset == "64" })
		Expect(e.attempts[retried+1]).To(Equal(e.attempts[retried]), "the retry repeats the chunk")
		var offset int
		for i, c := range slices.Delete(slices.Clone(e.attempts), retried, retried+1) {
			Expect(c.sequence).To(Equal(strconv.Itoa(i + 1)))
			Expect(c.offset).To(Equal(strconv.Itoa(offset)))
			size, err := strconv.Atoi(c.size)
			Expect(err).NotTo(HaveOccurred())
			offset += size
		}
		Expect(offset).To(Equal(300))
	})

	It("retries a chunk the edge failed with 500, and counts one refused with 4xx as failed", Label(testsupport.Op("logs.chunk.upload")), func(ctx SpecContext) {
		e.failOnce[0] = http.StatusInternalServerError
		e.failOnce[64] = http.StatusUnprocessableEntity
		Expect(run(ctx, "synthetic:normal:200ms:1kbps")).To(Equal(synthetic.Result{}))
		Expect(e.finishes).To(ConsistOf(HaveKeyWithValue("chunks_failed_count", BeNumerically("==", 1))))
		log, contiguous := e.log()
		Expect(contiguous).To(BeFalse(), "the refused chunk leaves a gap")
		Expect(log).To(Equal(synthetic.Log("J", 64)), "the retried chunk is stored")
	})

	It("stops when job.state says canceling, and finishes with exit status -1", Label(testsupport.Op("job.state")), func(ctx SpecContext) {
		e.state = "canceling"
		Expect(run(ctx, "synthetic:normal:1m")).To(Equal(synthetic.Result{Code: -1}), "it exits with its job's exit status")
		Expect(e.finishes).To(ConsistOf(And(HaveKeyWithValue("exit_status", "-1"), HaveKeyWithValue("signal_reason", "cancel"))))
	})

	It("finishes with the exit status fail names", Label(testsupport.Op("job.finish")), func(ctx SpecContext) {
		Expect(run(ctx, "synthetic:fail:3:0s")).To(Equal(synthetic.Result{Code: 3}), "it exits with its job's exit status")
		Expect(e.finishes).To(ConsistOf(HaveKeyWithValue("exit_status", "3")))
	})

	It("sends an identical second finish for duplicate_finish", Label(testsupport.Op("job.finish")), func(ctx SpecContext) {
		Expect(run(ctx, "synthetic:duplicate_finish:0s")).To(Equal(synthetic.Result{}))
		Expect(e.finishes).To(HaveLen(2))
		Expect(e.finishes[1]).To(Equal(e.finishes[0]))
	})

	It("acquires twice for slow_acquire", Label(testsupport.Op("job.acquire")), func(ctx SpecContext) {
		Expect(run(ctx, "synthetic:slow_acquire:1s:0s")).To(Equal(synthetic.Result{}))
		Expect(e.seen()[2:5]).To(Equal([]string{"job.acquire", "job.acquire", "job.start"}))
	})

	DescribeTable("stops sending after the phase crash_after names, exiting 1",
		func(ctx SpecContext, phase, last string) {
			res := run(ctx, "synthetic:crash_after:"+phase)
			Expect(res.Code).To(Equal(1))
			Expect(res.Reason).To(ContainSubstring("crash after " + phase))
			ops := e.seen()
			Expect(ops[len(ops)-1]).To(Equal(last))
			Expect(ops).NotTo(ContainElement("agent.disconnect"))
		},
		Entry("acquire", "acquire", "job.acquire"),
		Entry("start", "start", "job.start"),
		Entry("finish", "finish", "job.finish"),
	)

	It("pings again while the edge answers pause", Label(testsupport.Op("dispatch.ping")), func(ctx SpecContext) {
		e.pings = []string{"pause", "pause", ""}
		Expect(run(ctx, "synthetic:normal:0s")).To(Equal(synthetic.Result{}))
		ops := e.seen()
		Expect(ops[len(ops)-4:]).To(Equal([]string{"dispatch.ping", "dispatch.ping", "dispatch.ping", "agent.disconnect"}))
	})

	It("still disconnects when its environment is terminated as it pings after its job", Label(testsupport.Op("agent.disconnect")), func(ctx SpecContext) {
		terminated, terminate := context.WithCancel(ctx)
		defer terminate()
		inner := srv.Config.Handler
		srv.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			inner.ServeHTTP(w, r)
			if r.URL.Path == "/v3/ping" {
				terminate()
			}
		})
		run(terminated, "synthetic:normal:0s")
		ops := e.seen()
		Expect(ops[len(ops)-3:]).To(Equal([]string{"job.finish", "dispatch.ping", "agent.disconnect"}))
	})

	It("falls silent after start for stall_heartbeat, until its environment ends", func(ctx SpecContext) {
		ctx2, cancel := context.WithCancel(ctx)
		done := make(chan synthetic.Result)
		go func() { done <- run(ctx2, "synthetic:stall_heartbeat") }()
		Eventually(e.seen).Should(ContainElement("job.start"))
		sent := len(e.seen())
		beats := func() int {
			e.mu.Lock()
			defer e.mu.Unlock()
			return e.beats
		}
		Consistently(func() int { return len(e.seen()) }).WithTimeout(100 * time.Millisecond).Should(Equal(sent))
		// A heartbeat in flight when it stalled has landed by now.
		stalled := beats()
		Consistently(beats).WithTimeout(50*time.Millisecond).Should(Equal(stalled), "no heartbeat while stalled")
		cancel()
		Eventually(done).Should(Receive())
	})

	It("runs a command it can't read as a failure", func(ctx SpecContext) {
		Expect(run(ctx, "make test")).To(Equal(synthetic.Result{Code: 1}))
		Expect(e.finishes).To(ConsistOf(HaveKeyWithValue("exit_status", "1")))
	})
})
