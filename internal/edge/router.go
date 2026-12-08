// Package edge is the agent edge: the /v3 HTTP API the unmodified
// Buildkite agent calls (docs/adr/0006-ingress-and-native-api.md). The
// router authenticates every request it routes (docs/security.md "Ingress
// authentication") and hands it to the handler an operation's package
// registered; a request it routes nowhere is answered 404 unread.
package edge

import (
	"fmt"
	"net/http"
	"path"
	"strings"
	"time"

	"github.com/steading-ai/workshop/log"

	"github.com/steading-ai/thresh/internal/meter"
)

// OperationID is a dotted operation ID of
// docs/specs/coverage-manifest.yaml, such as job.start.
type OperationID string

// Base is the path every REST operation is registered under.
const Base = "/v3"

// StreamPingsPath is the streaming-pings RPC, at the origin's root rather
// than under Base (docs/specs/005-dispatch-streaming.md "Base URL").
const StreamPingsPath = "/agentedge.v1.AgentEdgeService/StreamPings"

// DefaultMaxBody is the decoded request body cap when Options leaves it
// unset.
const DefaultMaxBody = 10 << 20

// Options configures a Router.
type Options struct {
	Credentials Credentials
	// MaxBody caps a request body's decoded size; DefaultMaxBody when 0.
	MaxBody int64
	// Log receives access records; log.New("edge") when nil.
	Log *log.Logger
}

// Router routes /v3 requests to registered handlers.
type Router struct {
	mux     *http.ServeMux
	creds   Credentials
	maxBody int64
	log     *log.Logger
}

// New returns a router with no operations but StreamPings registered.
func New(o Options) *Router {
	rt := &Router{mux: http.NewServeMux(), creds: o.Credentials, maxBody: o.MaxBody, log: o.Log}
	if rt.maxBody <= 0 {
		rt.maxBody = DefaultMaxBody
	}
	if rt.log == nil {
		rt.log = log.New("edge")
	}
	rt.mux.Handle("POST "+StreamPingsPath, rt.wrap("dispatch.stream_pings", []CredKind{AgentAccessToken}, true, http.HandlerFunc(unimplemented)))
	return rt
}

// Register serves h for method and pattern, a path below Base in
// net/http's pattern syntax with {name} wildcards, which handlers read
// with Request.PathValue, unescaped. A wildcard can unescape to any
// string, `..` and `a/b` included, so h validates the identifiers it
// reads. Only a credential of one of kinds reaches h. It panics on an empty kinds or a pattern already registered:
// both are programming errors.
func (rt *Router) Register(op OperationID, method, pattern string, kinds []CredKind, h http.Handler) {
	if len(kinds) == 0 {
		panic(fmt.Sprintf("edge: %s registered with no credential kinds", op))
	}
	if !strings.HasPrefix(pattern, "/") {
		panic(fmt.Sprintf("edge: %s pattern %q must start with /", op, pattern))
	}
	rt.mux.Handle(method+" "+Base+pattern, rt.wrap(op, kinds, true, h))
}

// RegisterEncoded is Register for an operation whose handler reads the
// body as it was sent: the router caps its size, encoded, and leaves a
// gzip body and its Content-Encoding for h.
func (rt *Router) RegisterEncoded(op OperationID, method, pattern string, kinds []CredKind, h http.Handler) {
	if len(kinds) == 0 {
		panic(fmt.Sprintf("edge: %s registered with no credential kinds", op))
	}
	if !strings.HasPrefix(pattern, "/") {
		panic(fmt.Sprintf("edge: %s pattern %q must start with /", op, pattern))
	}
	rt.mux.Handle(method+" "+Base+pattern, rt.wrap(op, kinds, false, h))
}

// RegisterRoot is Register for an operation served at the origin's root
// rather than below Base, such as the workload-identity credential
// endpoint (docs/security.md "Workload identity"). path takes no
// wildcards.
func (rt *Router) RegisterRoot(op OperationID, method, path string, kinds []CredKind, h http.Handler) {
	if len(kinds) == 0 {
		panic(fmt.Sprintf("edge: %s registered with no credential kinds", op))
	}
	if !strings.HasPrefix(path, "/") || strings.HasPrefix(path, Base+"/") || strings.Contains(path, "{") {
		panic(fmt.Sprintf("edge: root %s path %q must start with /, take no wildcards and lie outside %s", op, path, Base))
	}
	rt.mux.Handle(method+" "+path, rt.wrap(op, kinds, true, h))
}

// RegisterPublic serves h for method and path, at the origin's root
// rather than below Base, to any caller: it reads no credential and no
// body. It is for the documents relying parties read, such as OIDC
// discovery (docs/security.md "Ingress authentication").
func (rt *Router) RegisterPublic(op OperationID, method, path string, h http.Handler) {
	if !strings.HasPrefix(path, "/") || strings.HasPrefix(path, Base+"/") {
		panic(fmt.Sprintf("edge: public %s path %q must start with / and lie outside %s", op, path, Base))
	}
	rt.mux.Handle(method+" "+path, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		sw := &statusWriter{ResponseWriter: w}
		defer func() { rt.access(r, op, sw.code(), start, Principal{}, nil) }()
		h.ServeHTTP(sw, r)
	}))
}

// ServeHTTP implements http.Handler. A path that isn't in clean form,
// such as one with `..`, `//` or a trailing slash, is answered 404 rather
// than redirected, so nothing is answered before authentication.
func (rt *Router) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	escaped := r.URL.EscapedPath()
	if _, pattern := rt.mux.Handler(r); pattern == "" || path.Clean(escaped) != escaped {
		start := time.Now()
		WriteError(w, http.StatusNotFound, MsgNotFound)
		rt.access(r, "", http.StatusNotFound, start, Principal{}, nil)
		return
	}
	rt.mux.ServeHTTP(w, r)
}

// wrap authenticates for kinds, reads the body under the cap, decoded
// when decode is set, and logs the request.
func (rt *Router) wrap(op OperationID, kinds []CredKind, decode bool, h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		sw := &statusWriter{ResponseWriter: w}
		var p Principal
		ctx, m := meter.Start(r.Context())
		r = r.WithContext(ctx)
		defer func() { rt.access(r, op, sw.code(), start, p, m) }()
		var e *Error
		if p, e = rt.authenticate(r, op, kinds); e != nil {
			e.Write(sw)
			return
		}
		r = r.WithContext(withPrincipal(r.Context(), p))
		read := readBody
		if !decode {
			read = readEncoded
		}
		if e := read(r, rt.maxBody); e != nil {
			e.Write(sw)
			return
		}
		h.ServeHTTP(sw, r)
	})
}

// access logs one request: never its body, query or credential (R27).
// With m, it logs the DynamoDB calls the request made and the capacity
// units they consumed.
func (rt *Router) access(r *http.Request, op OperationID, status int, start time.Time, p Principal, m *meter.Meter) {
	attrs := []any{"method", r.Method, "op", string(op), "status", status, "duration_ms", time.Since(start).Milliseconds()}
	if m != nil {
		attrs = append(attrs, "dynamodb_calls", m.Calls(), "capacity_units", m.CapacityUnits(), "read_units", m.ReadUnits(), "write_units", m.WriteUnits())
	}
	if p.Kind != "" {
		attrs = append(attrs, "credential", string(p.Kind), "env_id", p.EnvID)
		if p.JobID != "" {
			attrs = append(attrs, "job_id", p.JobID)
		}
	}
	rt.log.Info(r.Context(), "edge request", attrs...)
}

// unimplemented answers a gRPC call as Trailers-Only UNIMPLEMENTED, which
// a buffered gateway response can carry, so an agent in ping-mode auto
// falls back to polling (docs/specs/005-dispatch-streaming.md).
func unimplemented(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/grpc")
	w.Header().Set("Grpc-Status", "12")
	w.Header().Set("Grpc-Message", "streaming pings are not served; poll instead")
	w.WriteHeader(http.StatusOK)
}

// statusWriter remembers the status written.
type statusWriter struct {
	http.ResponseWriter
	status int
}

func (s *statusWriter) WriteHeader(code int) {
	if s.status == 0 {
		s.status = code
	}
	s.ResponseWriter.WriteHeader(code)
}

func (s *statusWriter) Write(b []byte) (int, error) {
	if s.status == 0 {
		s.status = http.StatusOK
	}
	return s.ResponseWriter.Write(b)
}

func (s *statusWriter) code() int {
	if s.status == 0 {
		return http.StatusOK
	}
	return s.status
}

// Unwrap lets http.ResponseController reach the underlying writer.
func (s *statusWriter) Unwrap() http.ResponseWriter { return s.ResponseWriter }
