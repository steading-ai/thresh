// Package artifacts serves artifacts.batch.create, artifacts.batch.update
// and artifacts.search (docs/specs/009-artifacts.md) over the use cases
// of internal/domain/artifact.
package artifacts

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"time"

	"github.com/steading-ai/workshop/log"

	"github.com/steading-ai/thresh/internal/domain/artifact"
	"github.com/steading-ai/thresh/internal/edge"
)

// Options configures the handlers.
type Options struct {
	Artifacts *artifact.Service
	// Log receives failures; log.New("edge.artifacts") when nil.
	Log *log.Logger
}

// The messages the handlers answer with. A create stops at any 4xx but
// 429, and an update and a search retry every status, so a refusal is a
// 4xx and only a failure that may pass is a 5xx
// (docs/specs/009-artifacts.md "Retry, deduplication and idempotency").
const (
	MsgForbidden = "this credential can't reach that job, artifact or build"
	MsgBody      = "the request body isn't the artifacts JSON the agent sends"
	MsgInvalid   = "the artifacts break a protocol rule or a limit"
	MsgConflict  = "the batch id was used for other artifacts, or the artifact can't move to that state"
	MsgInternal  = "internal error"
)

// Messages lists the message constants, for the suffix spec.
var Messages = []string{MsgForbidden, MsgBody, MsgInvalid, MsgConflict, MsgInternal}

type handler struct {
	o   Options
	log *log.Logger
}

// Register registers the three operations on rt.
func Register(rt *edge.Router, o Options) {
	h := &handler{o: o, log: o.Log}
	if h.log == nil {
		h.log = log.New("edge.artifacts")
	}
	kinds := []edge.CredKind{edge.JobAccessToken, edge.AgentAccessToken}
	rt.Register("artifacts.batch.create", http.MethodPost, "/jobs/{id}/artifacts", kinds, http.HandlerFunc(h.create))
	rt.Register("artifacts.batch.update", http.MethodPut, "/jobs/{id}/artifacts", kinds, http.HandlerFunc(h.update))
	rt.Register("artifacts.search", http.MethodGet, "/builds/{id}/artifacts/search", kinds, http.HandlerFunc(h.search))
}

// caller is the use cases' caller for the request's credential.
func caller(r *http.Request) artifact.Caller {
	p, _ := edge.PrincipalOf(r)
	if p.Kind == edge.JobAccessToken {
		return artifact.Caller{JobID: p.JobID}
	}
	return artifact.Caller{EnvID: p.EnvID}
}

// wireArtifact is an artifact as the agent sends it and a search answers
// it (docs/specs/009-artifacts.md "Artifact").
type wireArtifact struct {
	ID                string `json:"id"`
	JobID             string `json:"job_id"`
	Path              string `json:"path"`
	AbsolutePath      string `json:"absolute_path"`
	GlobPath          string `json:"glob_path"`
	FileSize          int64  `json:"file_size"`
	Sha1Sum           string `json:"sha1sum"`
	Sha256Sum         string `json:"sha256sum"`
	ContentType       string `json:"content_type,omitempty"`
	URL               string `json:"url,omitempty"`
	UploadDestination string `json:"upload_destination,omitempty"`
}

type batchRequest struct {
	ID                 string         `json:"id"`
	Artifacts          []wireArtifact `json:"artifacts"`
	UploadDestination  string         `json:"upload_destination"`
	MultipartSupported bool           `json:"multipart_supported"`
}

type action struct {
	URL        string `json:"url"`
	Method     string `json:"method"`
	Path       string `json:"path,omitempty"`
	FileInput  string `json:"file_input,omitempty"`
	PartNumber int    `json:"part_number,omitempty"`
}

type instructions struct {
	Action  *action           `json:"action,omitempty"`
	Actions []action          `json:"actions,omitempty"`
	Data    map[string]string `json:"data,omitempty"`
}

// batchResponse gives each artifact its own instructions, since each has
// its own key and size.
type batchResponse struct {
	ID                      string                  `json:"id"`
	ArtifactIDs             []string                `json:"artifact_ids"`
	UploadInstructions      *instructions           `json:"upload_instructions"`
	PerArtifactInstructions map[string]instructions `json:"per_artifact_instructions"`
}

func (h *handler) create(w http.ResponseWriter, r *http.Request) {
	var req batchRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		edge.WriteError(w, http.StatusBadRequest, MsgBody)
		return
	}
	in := artifact.CreateRequest{BatchID: req.ID, UploadDestination: req.UploadDestination, MultipartSupported: req.MultipartSupported}
	for _, a := range req.Artifacts {
		in.Artifacts = append(in.Artifacts, artifact.NewArtifact{
			Path: a.Path, AbsolutePath: a.AbsolutePath, FileSize: a.FileSize,
			Sha1Sum: a.Sha1Sum, Sha256Sum: a.Sha256Sum, ContentType: a.ContentType, URL: a.URL,
		})
	}
	out, err := h.o.Artifacts.Create(r.Context(), caller(r), r.PathValue("id"), in)
	if err != nil {
		h.fail(w, r, err)
		return
	}
	resp := batchResponse{ID: out.BatchID, ArtifactIDs: out.ArtifactIDs, PerArtifactInstructions: map[string]instructions{}}
	for id, in := range out.Instructions {
		var wi instructions
		if in.Form != nil {
			u, err := url.Parse(in.Form.URL)
			if err != nil {
				h.fail(w, r, err)
				return
			}
			// The agent replaces the URL's path with the action's, so the
			// action carries the whole path.
			path := u.EscapedPath()
			if path == "" {
				path = "/"
			}
			wi.Action = &action{URL: in.Form.URL, Method: http.MethodPost, Path: path, FileInput: "file"}
			wi.Data = in.Form.Fields
		}
		for _, p := range in.Parts {
			wi.Actions = append(wi.Actions, action{URL: p.URL, Method: http.MethodPut, PartNumber: p.Number})
		}
		resp.PerArtifactInstructions[id] = wi
	}
	writeJSON(w, http.StatusCreated, resp)
}

type updateRequest struct {
	Artifacts []struct {
		ID             string `json:"id"`
		State          string `json:"state"`
		Multipart      bool   `json:"multipart"`
		MultipartETags []struct {
			PartNumber int    `json:"part_number"`
			ETag       string `json:"etag"`
		} `json:"multipart_etags"`
	} `json:"artifacts"`
}

func (h *handler) update(w http.ResponseWriter, r *http.Request) {
	var req updateRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		edge.WriteError(w, http.StatusBadRequest, MsgBody)
		return
	}
	us := make([]artifact.StateUpdate, 0, len(req.Artifacts))
	for _, a := range req.Artifacts {
		u := artifact.StateUpdate{ID: a.ID, State: artifact.State(a.State)}
		for _, e := range a.MultipartETags {
			u.Parts = append(u.Parts, artifact.Part{Number: e.PartNumber, ETag: e.ETag})
		}
		us = append(us, u)
	}
	if err := h.o.Artifacts.Update(r.Context(), caller(r), r.PathValue("id"), us); err != nil {
		h.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, struct{}{})
}

// found is a search result: an artifact and its state, with created_at
// in RFC 3339.
type found struct {
	wireArtifact
	State     string `json:"state"`
	CreatedAt string `json:"created_at"`
}

func (h *handler) search(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	fs, err := h.o.Artifacts.Search(r.Context(), caller(r), r.PathValue("id"), artifact.Query{
		Query: q.Get("query"), Scope: q.Get("scope"), State: artifact.State(q.Get("state")),
		IncludeRetried: q.Get("include_retried_jobs") == "true", IncludeDuplicates: q.Get("include_duplicates") == "true",
	})
	if err != nil {
		h.fail(w, r, err)
		return
	}
	out := make([]found, 0, len(fs))
	for _, f := range fs {
		out = append(out, found{
			wireArtifact: wireArtifact{
				ID: f.ID, JobID: f.JobID, Path: f.Path, AbsolutePath: f.AbsolutePath, FileSize: f.FileSize,
				Sha1Sum: f.Sha1Sum, Sha256Sum: f.Sha256Sum, ContentType: f.ContentType,
				URL: f.DownloadURL, UploadDestination: f.UploadDestination,
			},
			State: string(f.State), CreatedAt: f.CreatedAt.UTC().Format(time.RFC3339Nano),
		})
	}
	writeJSON(w, http.StatusOK, out)
}

// fail answers a use case's error.
func (h *handler) fail(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, artifact.ErrForbidden), errors.Is(err, artifact.ErrNotFound):
		// Denials answer 403, never 404, so none reveals whether another
		// job's identifier exists (docs/security.md "Isolation").
		edge.WriteError(w, http.StatusForbidden, MsgForbidden)
	case errors.Is(err, artifact.ErrInvalid):
		edge.WriteError(w, http.StatusUnprocessableEntity, MsgInvalid)
	case errors.Is(err, artifact.ErrConflict):
		edge.WriteError(w, http.StatusConflict, MsgConflict)
	default:
		h.log.Error(r.Context(), "artifacts: request failed", "error", err.Error())
		edge.WriteError(w, http.StatusInternalServerError, MsgInternal)
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
