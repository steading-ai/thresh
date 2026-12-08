// Command recorder is the e2e replay suite's proxy in front of the gateway
// shim, on an agent's path to the edge. It forwards every request
// unchanged. A job whose acquired payload holds Marker is one it repeats:
// when the agent's own acquire, start or finish of that job succeeds, it
// sends the same request again before answering the agent, while the
// tokens it carries are still live, and records both answers with the
// job's version, read through the development route, before and after
// the repeat. It writes one JSON line per repeat to RECORDINGS, one per
// log chunk an agent uploads, for any job, to CHUNKS, and one per
// accepted artifact state update to ARTIFACTS.
//
// It also sends, with the pinned agent's API client, two requests the
// agent can't be made to send on cue, and writes each answer to PROBES:
// token.identity, which only upstream's end-to-end harness calls, with a
// registering agent's token before it forwards the registration; and
// dispatch.ping, with the agent token of a job whose command holds
// PingMarker, once it has forwarded and repeated the job's finish, since
// the agent's own ping after its job races the teardown its job's end
// starts.
//
//	UPSTREAM=http://shim-gateway:8080 RECORDINGS=/tmp/replays.jsonl CHUNKS=/tmp/chunks.jsonl ARTIFACTS=/tmp/artifacts.jsonl CACHE=/tmp/cache.jsonl PROBES=/tmp/probes.jsonl recorder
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
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/buildkite/agent/v4/api"
	"github.com/buildkite/agent/v4/logger"
)

// Replay is one recorded repeat of an agent's request.
type Replay struct {
	Op              string          `json:"op"`
	JobID           string          `json:"job_id"`
	Status          int             `json:"status"`
	Body            json.RawMessage `json:"body,omitempty"`
	ReplayStatus    int             `json:"replay_status"`
	ReplayBody      json.RawMessage `json:"replay_body,omitempty"`
	VersionBefore   uint64          `json:"version_before"`
	VersionAfter    uint64          `json:"version_after"`
	VersionReadFail string          `json:"version_read_error,omitempty"`
}

// Chunk is one log chunk an agent uploaded: its place in the job's log.
type Chunk struct {
	JobID  string `json:"job_id"`
	Offset uint64 `json:"offset"`
	Size   uint64 `json:"size"`
}

// ArtifactUpdate is one accepted artifacts.batch.update: its job and the
// states it carried, as the agent sent them.
type ArtifactUpdate struct {
	JobID string          `json:"job_id"`
	Body  json.RawMessage `json:"body"`
}

// artifactUpdate is the path of an agent's artifact state update.
var artifactUpdate = regexp.MustCompile(`^/v3/jobs/([^/]+)/artifacts$`)

// CacheCall is one cache registry request and its answer. A request
// carries no job, so specs tell theirs apart by target paths.
type CacheCall struct {
	Op       string          `json:"op"`
	Status   int             `json:"status"`
	Request  json.RawMessage `json:"request"`
	Response json.RawMessage `json:"response"`
}

// Probe is one request the recorder sent itself: the operation, and the
// part of the answer a spec checks or the error.
type Probe struct {
	Op               string `json:"op"`
	OrganizationSlug string `json:"organization_slug,omitempty"`
	Action           string `json:"action,omitempty"`
	Error            string `json:"error,omitempty"`
}

// PingMarker, in a job's command, makes the job one the recorder pings
// for.
const PingMarker = "thresh-e2e-ping"

// probeTimeout bounds each request the recorder sends itself.
const probeTimeout = 30 * time.Second

// jobCall is the path of an agent's acquire or finish of a job.
var jobCall = regexp.MustCompile(`^/v3/jobs/([^/]+)/(acquire|finish)$`)

// cacheCall is the path of a cache registry request: the registry, then
// the operation's path segment, empty for the registry itself.
var cacheCall = regexp.MustCompile(`^/v3/cache_registries/[^/]+(?:/([a-z]+))?$`)

// chunkUpload is the path of an agent's log chunk upload.
var chunkUpload = regexp.MustCompile(`^/v3/jobs/([^/]+)/chunks$`)

// repeated are the agent's requests the recorder repeats.
var repeated = regexp.MustCompile(`^/v3/jobs/([^/]+)/(acquire|start|finish)$`)

// Marker, in a job's command, makes the job one the recorder repeats.
const Marker = "thresh-e2e-replay"

// devToken is the development route's token in compose.yaml.
const devToken = "thresh-dev"

func main() {
	upstream, out, chunks, artifacts, caches, probes := os.Getenv("UPSTREAM"), os.Getenv("RECORDINGS"), os.Getenv("CHUNKS"), os.Getenv("ARTIFACTS"), os.Getenv("CACHE"), os.Getenv("PROBES")
	if upstream == "" || out == "" || chunks == "" || artifacts == "" || caches == "" || probes == "" {
		log.Fatal("recorder: UPSTREAM, RECORDINGS, CHUNKS, ARTIFACTS, CACHE and PROBES are required")
	}
	r := &recorder{upstream: upstream, out: out, chunks: chunks, artifacts: artifacts, caches: caches, probes: probes, client: &http.Client{Timeout: 60 * time.Second}, marked: map[string]bool{}, agents: map[string]string{}}
	log.Fatal((&http.Server{Addr: ":8080", Handler: r, ReadHeaderTimeout: 10 * time.Second}).ListenAndServe())
}

type recorder struct {
	upstream, out, chunks string
	artifacts, caches     string
	probes                string
	// agents holds the agent token of each acquired job to ping for, by
	// job ID.
	agents map[string]string
	client *http.Client
	mu     sync.Mutex
	marked map[string]bool
}

func (r *recorder) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	body, err := io.ReadAll(req.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if req.Method == http.MethodPost && req.URL.Path == "/v3/register" {
		r.identity(req)
	}
	status, header, respBody, err := r.send(req.Context(), req, body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	if m := chunkUpload.FindStringSubmatch(req.URL.Path); m != nil && req.Method == http.MethodPost && status/100 == 2 {
		q := req.URL.Query()
		offset, err1 := strconv.ParseUint(q.Get("offset"), 10, 64)
		size, err2 := strconv.ParseUint(q.Get("size"), 10, 64)
		if err1 == nil && err2 == nil {
			r.append(r.chunks, Chunk{JobID: m[1], Offset: offset, Size: size})
		}
	}
	if m := artifactUpdate.FindStringSubmatch(req.URL.Path); m != nil && req.Method == http.MethodPut && status/100 == 2 {
		r.append(r.artifacts, ArtifactUpdate{JobID: m[1], Body: jsonOrNil(body)})
	}
	if m := cacheCall.FindStringSubmatch(req.URL.Path); m != nil {
		op := m[1]
		if op == "" {
			op = "registry"
		}
		r.append(r.caches, CacheCall{Op: op, Status: status, Request: jsonOrNil(body), Response: jsonOrNil(respBody)})
	}
	if m := repeated.FindStringSubmatch(req.URL.Path); m != nil && status/100 == 2 && r.repeats(m[1], m[2], respBody) {
		r.repeat(req, body, Replay{Op: "job." + m[2], JobID: m[1], Status: status, Body: jsonOrNil(respBody)})
	}
	if job := jobCall.FindStringSubmatch(req.URL.Path); job != nil && status/100 == 2 {
		switch {
		case job[2] == "acquire" && bytes.Contains(respBody, []byte(PingMarker)):
			if token, ok := strings.CutPrefix(req.Header.Get("Authorization"), "Token "); ok {
				r.mu.Lock()
				r.agents[job[1]] = token
				r.mu.Unlock()
			}
		case job[2] == "finish":
			r.ping(req, job[1])
		}
	}
	for k, vs := range header {
		for _, v := range vs {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(status)
	_, _ = w.Write(respBody)
}

// identity reads the identity of the registering agent's token and
// records it.
func (r *recorder) identity(req *http.Request) {
	const op = "token.identity"
	token, ok := strings.CutPrefix(req.Header.Get("Authorization"), "Token ")
	if !ok {
		r.append(r.probes, Probe{Op: op, Error: "the registration carries no token"})
		return
	}
	ctx, cancel := probeContext(req)
	defer cancel()
	id, _, err := r.agentClient(token).GetTokenIdentity(ctx)
	if err != nil {
		r.append(r.probes, Probe{Op: op, Error: err.Error()})
		return
	}
	r.append(r.probes, Probe{Op: op, OrganizationSlug: id.OrganizationSlug})
}

// ping pings with the agent token that acquired job, whose finish was
// just forwarded, when the job is one to ping for, and records the answer.
func (r *recorder) ping(req *http.Request, job string) {
	r.mu.Lock()
	token, ok := r.agents[job]
	delete(r.agents, job)
	r.mu.Unlock()
	if !ok {
		return
	}
	const op = "dispatch.ping"
	ctx, cancel := probeContext(req)
	defer cancel()
	p, _, err := r.agentClient(token).Ping(ctx)
	if err != nil {
		r.append(r.probes, Probe{Op: op, Error: err.Error()})
		return
	}
	r.append(r.probes, Probe{Op: op, Action: p.Action})
}

// probeContext outlives req, so an agent dropping its connection doesn't
// cancel a probe its request set off.
func probeContext(req *http.Request) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(req.Context()), probeTimeout)
}

// agentClient is the pinned agent's API client presenting token. It's
// left to build its own HTTP client, as only then does it attach the
// token.
func (r *recorder) agentClient(token string) *api.Client {
	return api.NewClient(logger.Discard, api.Config{Endpoint: r.upstream + "/v3/", Token: token, Timeout: r.client.Timeout})
}

// repeats reports whether op on job is one to repeat, marking the job
// when its acquired payload holds Marker.
func (r *recorder) repeats(job, op string, respBody []byte) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if op == "acquire" && bytes.Contains(respBody, []byte(Marker)) {
		r.marked[job] = true
	}
	return r.marked[job]
}

// repeat sends req again and records both answers with the job's version
// around the repeat.
func (r *recorder) repeat(req *http.Request, body []byte, rec Replay) {
	ctx := req.Context()
	var err error
	if rec.VersionBefore, err = r.version(ctx, rec.JobID); err != nil {
		rec.VersionReadFail = err.Error()
	}
	status, _, replayBody, err := r.send(ctx, req, body)
	if err != nil {
		rec.ReplayBody = jsonOrNil([]byte(fmt.Sprintf("%q", err.Error())))
	} else {
		rec.ReplayStatus, rec.ReplayBody = status, jsonOrNil(replayBody)
	}
	if rec.VersionAfter, err = r.version(ctx, rec.JobID); err != nil {
		rec.VersionReadFail = err.Error()
	}
	r.append(r.out, rec)
}

// append writes v to the file at path as one JSON line.
func (r *recorder) append(path string, v any) {
	line, err := json.Marshal(v)
	if err != nil {
		log.Printf("recorder: %v", err)
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		log.Printf("recorder: %v", err)
		return
	}
	_, err = f.Write(append(line, '\n'))
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		log.Printf("recorder: %v", err)
	}
}

// send forwards req, with body, upstream and returns the answer.
func (r *recorder) send(ctx context.Context, req *http.Request, body []byte) (int, http.Header, []byte, error) {
	out, err := http.NewRequestWithContext(ctx, req.Method, r.upstream+req.URL.RequestURI(), bytes.NewReader(body))
	if err != nil {
		return 0, nil, nil, err
	}
	out.Header = req.Header.Clone()
	// Left to the transport, which then hands back the body decoded, so
	// repeats can look for Marker in it.
	out.Header.Del("Accept-Encoding")
	resp, err := r.client.Do(out)
	if err != nil {
		return 0, nil, nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	b, err := io.ReadAll(resp.Body)
	return resp.StatusCode, resp.Header, b, err
}

// version reads the job's version through the development route.
func (r *recorder) version(ctx context.Context, jobID string) (uint64, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, r.upstream+"/dev/v1/jobs/"+jobID, nil)
	if err != nil {
		return 0, err
	}
	req.Header.Set("Authorization", "Bearer "+devToken)
	resp, err := r.client.Do(req)
	if err != nil {
		return 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("GET job %s: %s", jobID, resp.Status)
	}
	var j struct {
		Version uint64 `json:"version"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&j); err != nil {
		return 0, err
	}
	return j.Version, nil
}

func jsonOrNil(b []byte) json.RawMessage {
	if json.Valid(b) {
		return b
	}
	return nil
}
