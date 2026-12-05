// Package cache serves the cache registry's seven operations
// (docs/specs/013-cache.md) over the use cases of internal/domain/cache.
// Every answer below 500 is JSON with the field types the agent decodes
// strictly, and a miss on peek or retrieve is a 404 with the exact message
// the agent matches.
package cache

import (
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/steading-ai/workshop/log"

	"github.com/steading-ai/thresh/internal/domain/cache"
	"github.com/steading-ai/thresh/internal/edge"
)

// Options configures the handlers.
type Options struct {
	Cache *cache.Service
	// Log receives failures; log.New("edge.cache") when nil.
	Log *log.Logger
}

// The messages the handlers answer with. MsgEntryNotFound and
// MsgRegistryNotFound are the agent's own, matched exactly
// (docs/specs/013-cache.md "Response convention").
const (
	MsgEntryNotFound    = "Cache entry not found"
	MsgRegistryNotFound = "Cache registry not found"
	MsgUploadNotFound   = "Cache upload not found"
	MsgBody             = "the request body isn't the cache JSON the agent sends"
	MsgInvalid          = "the request breaks a cache protocol rule or limit"
	MsgInternal         = "internal error"
)

// Messages lists the message constants, for the suffix spec.
var Messages = []string{MsgEntryNotFound, MsgRegistryNotFound, MsgUploadNotFound, MsgBody, MsgInvalid, MsgInternal}

type handler struct {
	o   Options
	log *log.Logger
}

// Register registers the seven operations on rt, for job tokens: inside a
// job the agent's access token is its job's.
func Register(rt *edge.Router, o Options) {
	h := &handler{o: o, log: o.Log}
	if h.log == nil {
		h.log = log.New("edge.cache")
	}
	kinds := []edge.CredKind{edge.JobAccessToken}
	const base = "/cache_registries/{registry}"
	rt.Register("cache.registry.get", http.MethodGet, base, kinds, http.HandlerFunc(h.registry))
	rt.Register("cache.entry.peek", http.MethodPost, base+"/peek", kinds, http.HandlerFunc(h.peek))
	rt.Register("cache.entry.create", http.MethodPut, base+"/store", kinds, http.HandlerFunc(h.create))
	rt.Register("cache.entry.commit", http.MethodPut, base+"/commit", kinds, http.HandlerFunc(h.commit))
	rt.Register("cache.entry.retrieve", http.MethodPost, base+"/retrieve", kinds, http.HandlerFunc(h.retrieve))
	rt.Register("cache.entry.expire", http.MethodPost, base+"/expire", kinds, http.HandlerFunc(h.expire))
	rt.Register("cache.entry.confirm", http.MethodPost, base+"/confirm", kinds, http.HandlerFunc(h.confirm))
}

// The wire types (docs/specs/013-cache.md "Wire format").

type keyPart struct {
	Value     string `json:"value"`
	Mandatory bool   `json:"mandatory"`
}

type digest struct {
	Algorithm string `json:"algorithm"`
	Value     string `json:"value"`
}

type blob struct {
	Digest      digest `json:"digest"`
	FileSize    int64  `json:"file_size"`
	Compression string `json:"compression"`
}

// address is the request fields every entry operation but commit sends.
type address struct {
	TargetPaths []string  `json:"target_paths"`
	CacheKey    []keyPart `json:"cache_key"`
}

func (a address) domain() cache.Address {
	out := cache.Address{Paths: a.TargetPaths}
	for _, p := range a.CacheKey {
		out.Key = append(out.Key, cache.KeyPart{Value: p.Value, Mandatory: p.Mandatory})
	}
	return out
}

func wireAddress(a cache.Address) address {
	out := address{TargetPaths: a.Paths, CacheKey: []keyPart{}}
	for _, p := range a.Key {
		out.CacheKey = append(out.CacheKey, keyPart{Value: p.Value, Mandatory: p.Mandatory})
	}
	return out
}

func wireBlobs(b cache.Blob) []blob {
	return []blob{{Digest: digest{Algorithm: b.Algorithm, Value: b.Digest}, FileSize: b.FileSize, Compression: b.Compression}}
}

// guarded is expire's and confirm's request: the resolved entry's
// address, its scopes, which the server derives again from the job and
// so ignores, and its upload ID.
type guarded struct {
	address
	Scopes   map[string]string `json:"scopes"`
	UploadID string            `json:"upload_id"`
}

type createRequest struct {
	address
	Blobs    []blob `json:"blobs"`
	Platform string `json:"platform"`
}

type commitRequest struct {
	UploadID string `json:"upload_id"`
}

type registryResponse struct {
	UUID  string `json:"uuid"`
	Name  string `json:"name"`
	Store string `json:"store"`
}

type peekResponse struct {
	address
	Blobs []blob `json:"blobs"`
	Store string `json:"store"`
}

type createResponse struct {
	UploadID      string `json:"upload_id"`
	RetentionDays int64  `json:"retention_days"`
	Multipart     bool   `json:"multipart"`
}

type attempt struct {
	CacheKey []string          `json:"cache_key"`
	Scopes   map[string]string `json:"scopes"`
	Outcome  string            `json:"outcome"`
}

type diagnostics struct {
	CacheKey         []string            `json:"cache_key"`
	ScopeCandidates  []map[string]string `json:"scope_candidates"`
	Attempts         []attempt           `json:"attempts"`
	BudgetExhausted  bool                `json:"budget_exhausted"`
	SearchIncomplete bool                `json:"search_incomplete"`
}

type retrieveResponse struct {
	address
	Blobs              []blob            `json:"blobs"`
	ExpiresAt          string            `json:"expires_at"`
	RetentionDays      int64             `json:"retention_days"`
	Store              string            `json:"store"`
	Fallback           bool              `json:"fallback"`
	Scopes             map[string]string `json:"scopes"`
	UploadID           string            `json:"upload_id"`
	RestoreDiagnostics *diagnostics      `json:"restore_diagnostics"`
}

type missResponse struct {
	Message            string       `json:"message"`
	RestoreDiagnostics *diagnostics `json:"restore_diagnostics,omitempty"`
}

type expireResponse struct {
	Existed bool `json:"existed"`
}

// scopes is how the agent shows and echoes an entry's scope: its
// pipeline, by slug.
func scopes(s cache.Scope) map[string]string { return map[string]string{"pipeline": s.PipelineSlug} }

func wireDiagnostics(s cache.Search) *diagnostics {
	sc := scopes(s.Scope)
	d := &diagnostics{CacheKey: s.Values, ScopeCandidates: []map[string]string{sc}, Attempts: []attempt{}, BudgetExhausted: s.BudgetExhausted}
	if d.CacheKey == nil {
		d.CacheKey = []string{}
	}
	for _, a := range s.Attempts {
		d.Attempts = append(d.Attempts, attempt{CacheKey: a.Values, Scopes: sc, Outcome: string(a.Outcome)})
	}
	return d
}

func jobID(r *http.Request) string {
	p, _ := edge.PrincipalOf(r)
	return p.JobID
}

// writeJSON answers status with v as JSON.
func writeJSON(w http.ResponseWriter, status int, v any) {
	body, _ := json.Marshal(v)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

// decode reads the request body into v, answering 400 when it isn't JSON.
func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	if err := json.NewDecoder(r.Body).Decode(v); err != nil {
		edge.WriteError(w, http.StatusBadRequest, MsgBody)
		return false
	}
	return true
}

// fail answers err: the agent's own message for a missing registry or
// entry, 400 for an invalid request, and 500 for the rest, which the
// agent retries.
func (h *handler) fail(w http.ResponseWriter, r *http.Request, op string, err error) {
	switch {
	case errors.Is(err, cache.ErrRegistryNotFound):
		edge.WriteError(w, http.StatusNotFound, MsgRegistryNotFound)
	case errors.Is(err, cache.ErrEntryNotFound):
		edge.WriteError(w, http.StatusNotFound, MsgEntryNotFound)
	case errors.Is(err, cache.ErrUploadNotFound):
		edge.WriteError(w, http.StatusNotFound, MsgUploadNotFound)
	case errors.Is(err, cache.ErrInvalid):
		edge.WriteError(w, http.StatusBadRequest, MsgInvalid)
	default:
		h.log.Error(r.Context(), "cache operation failed", "op", op, "job_id", jobID(r), "error", err.Error())
		edge.WriteError(w, http.StatusInternalServerError, MsgInternal)
	}
}

func (h *handler) registry(w http.ResponseWriter, r *http.Request) {
	reg, err := h.o.Cache.Registry(r.Context(), jobID(r), r.PathValue("registry"))
	if err != nil {
		h.fail(w, r, "cache.registry.get", err)
		return
	}
	writeJSON(w, http.StatusOK, registryResponse{UUID: reg.UUID, Name: reg.Name, Store: reg.Store})
}

func (h *handler) peek(w http.ResponseWriter, r *http.Request) {
	var req address
	if !decode(w, r, &req) {
		return
	}
	e, err := h.o.Cache.Peek(r.Context(), jobID(r), r.PathValue("registry"), req.domain())
	if err != nil {
		h.fail(w, r, "cache.entry.peek", err)
		return
	}
	writeJSON(w, http.StatusOK, peekResponse{address: wireAddress(e.Address), Blobs: wireBlobs(e.Blob), Store: cache.StoreAgentManaged})
}

func (h *handler) create(w http.ResponseWriter, r *http.Request) {
	var req createRequest
	if !decode(w, r, &req) {
		return
	}
	in := cache.Create{Address: req.domain(), Platform: req.Platform}
	for _, b := range req.Blobs {
		in.Blobs = append(in.Blobs, cache.Blob{Algorithm: b.Digest.Algorithm, Digest: b.Digest.Value, FileSize: b.FileSize, Compression: b.Compression})
	}
	u, err := h.o.Cache.Create(r.Context(), jobID(r), r.PathValue("registry"), in)
	if err != nil {
		h.fail(w, r, "cache.entry.create", err)
		return
	}
	writeJSON(w, http.StatusOK, createResponse{UploadID: u.ID, RetentionDays: h.o.Cache.RetentionDays()})
}

func (h *handler) commit(w http.ResponseWriter, r *http.Request) {
	var req commitRequest
	if !decode(w, r, &req) {
		return
	}
	if err := h.o.Cache.Commit(r.Context(), jobID(r), r.PathValue("registry"), req.UploadID); err != nil {
		h.fail(w, r, "cache.entry.commit", err)
		return
	}
	writeJSON(w, http.StatusOK, struct{}{})
}

func (h *handler) retrieve(w http.ResponseWriter, r *http.Request) {
	var req address
	if !decode(w, r, &req) {
		return
	}
	hit, search, err := h.o.Cache.Retrieve(r.Context(), jobID(r), r.PathValue("registry"), req.domain())
	if errors.Is(err, cache.ErrEntryNotFound) {
		writeJSON(w, http.StatusNotFound, missResponse{Message: MsgEntryNotFound, RestoreDiagnostics: wireDiagnostics(search)})
		return
	}
	if err != nil {
		h.fail(w, r, "cache.entry.retrieve", err)
		return
	}
	writeJSON(w, http.StatusOK, retrieveResponse{
		address: wireAddress(hit.Address), Blobs: wireBlobs(hit.Blob),
		ExpiresAt: hit.ExpiresAt.UTC().Format(time.RFC3339), RetentionDays: h.o.Cache.RetentionDays(),
		Store: cache.StoreAgentManaged, Fallback: hit.Fallback, Scopes: scopes(hit.Scope), UploadID: hit.UploadID,
		RestoreDiagnostics: wireDiagnostics(search),
	})
}

func (h *handler) expire(w http.ResponseWriter, r *http.Request) {
	var req guarded
	if !decode(w, r, &req) {
		return
	}
	existed, err := h.o.Cache.Expire(r.Context(), jobID(r), r.PathValue("registry"), req.domain(), req.UploadID)
	if err != nil {
		h.fail(w, r, "cache.entry.expire", err)
		return
	}
	writeJSON(w, http.StatusOK, expireResponse{Existed: existed})
}

func (h *handler) confirm(w http.ResponseWriter, r *http.Request) {
	var req guarded
	if !decode(w, r, &req) {
		return
	}
	if err := h.o.Cache.Confirm(r.Context(), jobID(r), r.PathValue("registry"), req.domain(), req.UploadID); err != nil {
		h.fail(w, r, "cache.entry.confirm", err)
		return
	}
	writeJSON(w, http.StatusOK, struct{}{})
}
