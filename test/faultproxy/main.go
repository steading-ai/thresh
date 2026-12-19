// Command faultproxy is a test-only HTTP reverse proxy that injects faults
// between agents and Thresh's edge, so the e2e suite's faults specs see
// what Thresh does when a request or its answer is lost, late, repeated or
// refused (docs/specs/014-error-handling-and-reliability.md). It forwards
// every request to UPSTREAM, acting on those a rule matches, and serves a
// control API on CONTROL_ADDR:
//
//   - PUT /rules replaces the rules with a rules file (Rules) in the body,
//     and forgets the hits;
//   - DELETE /rules removes every rule, and forgets the hits;
//   - GET /hits answers the hits, one JSON object per line.
//
// It serves the proxied requests on LISTEN, :8080 when unset. RULES names
// a rules file to start with; without it there are none, and the proxy
// forwards everything unchanged. When DEV_TOKEN is set, a hit on
// a request about a job records the job's version through UPSTREAM's
// development route once the request was forwarded, so a spec can tell
// whether a later retry moved the job again.
//
//	UPSTREAM=http://recorder:8080 CONTROL_ADDR=:8081 DEV_TOKEN=thresh-dev faultproxy
//
// It is no part of Thresh: nothing but the e2e and load suites start it.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"regexp"
	"sync"
	"time"
)

// Hit is one request a rule acted on.
type Hit struct {
	Rule   string `json:"rule"`
	Action string `json:"action"`
	Method string `json:"method"`
	Path   string `json:"path"`
	// JobID is the job the request's path names, if any.
	JobID string `json:"job_id,omitempty"`
	// Status is the upstream's answer to a request the proxy forwarded,
	// and Copies its answers to the copies Duplicate or DropResponse sent;
	// 0 is no answer.
	Status int   `json:"status,omitempty"`
	Copies []int `json:"copies,omitempty"`
	// Version is the job's version once the request was forwarded, before
	// any copy of it.
	Version uint64 `json:"version,omitempty"`
	Error   string `json:"error,omitempty"`
}

// jobPath finds the job a request's path names.
var jobPath = regexp.MustCompile(`^/v3/jobs/([^/]+)/`)

func main() {
	upstream, control := os.Getenv("UPSTREAM"), os.Getenv("CONTROL_ADDR")
	if upstream == "" || control == "" {
		log.Fatal("faultproxy: UPSTREAM and CONTROL_ADDR are required")
	}
	p := &proxy{upstream: upstream, devToken: os.Getenv("DEV_TOKEN"), client: newClient(), faults: newFaults(Rules{})}
	if path := os.Getenv("RULES"); path != "" {
		data, err := os.ReadFile(path)
		if err != nil {
			log.Fatal(err)
		}
		r, err := Parse(data)
		if err != nil {
			log.Fatalf("faultproxy: %s: %v", path, err)
		}
		p.faults = newFaults(r)
	}
	go func() {
		log.Fatal((&http.Server{Addr: control, Handler: p.controls(), ReadHeaderTimeout: 10 * time.Second}).ListenAndServe())
	}()
	listen := os.Getenv("LISTEN")
	if listen == "" {
		listen = ":8080"
	}
	log.Fatal((&http.Server{Addr: listen, Handler: p, ReadHeaderTimeout: 10 * time.Second}).ListenAndServe())
}

type proxy struct {
	upstream, devToken string
	client             *http.Client

	mu     sync.Mutex
	faults *faults
	hits   []Hit
}

func (p *proxy) controls() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("PUT /rules", func(w http.ResponseWriter, r *http.Request) {
		data, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		rules, err := Parse(data)
		if err != nil {
			http.Error(w, err.Error(), http.StatusUnprocessableEntity)
			return
		}
		p.reset(newFaults(rules))
	})
	mux.HandleFunc("DELETE /rules", func(http.ResponseWriter, *http.Request) { p.reset(newFaults(Rules{})) })
	mux.HandleFunc("GET /hits", func(w http.ResponseWriter, _ *http.Request) {
		p.mu.Lock()
		defer p.mu.Unlock()
		enc := json.NewEncoder(w)
		for _, h := range p.hits {
			_ = enc.Encode(h)
		}
	})
	return mux
}

func (p *proxy) reset(f *faults) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.faults, p.hits = f, nil
}

func (p *proxy) current() *faults {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.faults
}

// newClient is the client the proxy forwards with, which hands back a
// redirect as the upstream answered it. It keeps a connection for each
// of the load suite's agents, so a TLS upstream isn't handshaken with
// for most requests.
func newClient() *http.Client {
	return &http.Client{
		Timeout:       60 * time.Second,
		Transport:     &http.Transport{Proxy: http.ProxyFromEnvironment, MaxIdleConnsPerHost: 256, IdleConnTimeout: 90 * time.Second, ForceAttemptHTTP2: true},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

// record keeps h, unless the rules that acted, f, were replaced since, so
// a request still in flight when a spec changed the rules isn't counted
// against the next.
func (p *proxy) record(f *faults, h Hit) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.faults == f {
		p.hits = append(p.hits, h)
	}
}

func (p *proxy) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	body, err := io.ReadAll(req.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	f := p.current()
	rule, ok := f.decide(req.Method, req.URL.Path)
	if !ok {
		p.forward(w, req, body)
		return
	}
	h := Hit{Rule: rule.Name, Action: rule.Action, Method: req.Method, Path: req.URL.Path}
	if m := jobPath.FindStringSubmatch(req.URL.Path); m != nil {
		h.JobID = m[1]
	}
	switch rule.Action {
	case DropRequest:
		p.record(f, h)
		hangUp(w)
	case DropResponse:
		status, _, _, err := p.send(req.Context(), req, body)
		h.Status = status
		if err != nil {
			h.Error = err.Error()
		}
		p.version(req.Context(), &h)
		for range rule.Copies {
			status, _, _, err := p.send(req.Context(), req, body)
			if err != nil && h.Error == "" {
				h.Error = err.Error()
			}
			h.Copies = append(h.Copies, status)
		}
		p.record(f, h)
		hangUp(w)
	case Delay:
		select {
		case <-time.After(rule.Delay):
		case <-req.Context().Done():
			h.Error = "the client left during the delay"
			p.record(f, h)
			return
		}
		h.Status = p.forward(w, req, body)
		p.record(f, h)
	case Status:
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(rule.Status)
		_, _ = fmt.Fprintf(w, `{"message":"fault proxy rule %s"}`, rule.Name)
		h.Status = rule.Status
		p.record(f, h)
	case Duplicate:
		h.Status, h.Copies = p.duplicate(w, req, body, rule.Copies)
		p.version(req.Context(), &h)
		p.record(f, h)
	}
}

// duplicate sends req and copies copies of it at once, answers with req's
// answer, and returns every status.
func (p *proxy) duplicate(w http.ResponseWriter, req *http.Request, body []byte, copies int) (int, []int) {
	type answer struct {
		status int
		header http.Header
		body   []byte
		err    error
	}
	answers := make([]answer, copies+1)
	var wg sync.WaitGroup
	for i := range answers {
		wg.Go(func() {
			a := &answers[i]
			a.status, a.header, a.body, a.err = p.send(req.Context(), req, body)
		})
	}
	wg.Wait()
	statuses := make([]int, copies)
	for i := range statuses {
		statuses[i] = answers[i+1].status
	}
	first := answers[0]
	if first.err != nil {
		http.Error(w, first.err.Error(), http.StatusBadGateway)
		return 0, statuses
	}
	write(w, first.status, first.header, first.body)
	return first.status, statuses
}

// forward sends req upstream and answers with its answer, returning the
// status.
func (p *proxy) forward(w http.ResponseWriter, req *http.Request, body []byte) int {
	status, header, respBody, err := p.send(req.Context(), req, body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return 0
	}
	write(w, status, header, respBody)
	return status
}

func write(w http.ResponseWriter, status int, header http.Header, body []byte) {
	for k, vs := range header {
		for _, v := range vs {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

// hangUp closes the client's connection without an answer.
func hangUp(w http.ResponseWriter) {
	conn, _, err := http.NewResponseController(w).Hijack()
	if err != nil {
		panic(http.ErrAbortHandler)
	}
	_ = conn.Close()
}

// send forwards req, with body, upstream and returns the answer.
func (p *proxy) send(ctx context.Context, req *http.Request, body []byte) (int, http.Header, []byte, error) {
	out, err := http.NewRequestWithContext(ctx, req.Method, p.upstream+req.URL.RequestURI(), bytes.NewReader(body))
	if err != nil {
		return 0, nil, nil, err
	}
	out.Header = req.Header.Clone()
	out.Header.Del("Accept-Encoding")
	resp, err := p.client.Do(out)
	if err != nil {
		return 0, nil, nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	b, err := io.ReadAll(resp.Body)
	return resp.StatusCode, resp.Header, b, err
}

// version records h's job's version through the development route.
func (p *proxy) version(ctx context.Context, h *Hit) {
	if p.devToken == "" || h.JobID == "" {
		return
	}
	req, err := http.NewRequestWithContext(context.WithoutCancel(ctx), http.MethodGet, p.upstream+"/dev/v1/jobs/"+h.JobID, nil)
	if err != nil {
		h.Error = err.Error()
		return
	}
	req.Header.Set("Authorization", "Bearer "+p.devToken)
	resp, err := p.client.Do(req)
	if err != nil {
		h.Error = err.Error()
		return
	}
	defer func() { _ = resp.Body.Close() }()
	var j struct {
		Version uint64 `json:"version"`
	}
	if resp.StatusCode != http.StatusOK {
		h.Error = "GET job " + h.JobID + ": " + resp.Status
		return
	}
	if err := json.NewDecoder(resp.Body).Decode(&j); err != nil {
		h.Error = err.Error()
		return
	}
	h.Version = j.Version
}
