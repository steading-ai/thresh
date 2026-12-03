package s3spike

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Form is one kind of upload instruction the stub issues.
type Form string

// The upload forms (docs/specs/009-artifacts.md "artifacts.storage.upload").
const (
	// FormPOST is a single presigned form POST with a POST policy.
	FormPOST Form = "form POST"
	// FormPUT is one action holding a presigned PutObject URL.
	FormPUT Form = "PUT"
	// FormMultipart is presigned UploadPart URLs, completed on update.
	FormMultipart Form = "multipart"
)

// Forms lists the upload forms in table order.
var Forms = []Form{FormPOST, FormPUT, FormMultipart}

// partSize is the size of each multipart part the stub plans: above S3's
// 5 MiB minimum for every part but the last.
const partSize = 6 << 20

const presignFor = 15 * time.Minute

type stubArtifact struct {
	ID, Path, Key, UploadID string
	Size                    int64
	Sha256                  string
	Finished                bool
}

// stub answers the three /v3 artifact operations for one job, issuing
// form instructions, and records what happened.
type stub struct {
	h    *harness
	form Form

	mu        sync.Mutex
	artifacts map[string]*stubArtifact
	errs      []string
}

func (s *stub) fail(format string, args ...any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.errs = append(s.errs, fmt.Sprintf(format, args...))
}

func (s *stub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/artifacts") && strings.HasPrefix(r.URL.Path, "/v3/jobs/"):
		s.create(w, r)
	case r.Method == http.MethodPut && strings.HasSuffix(r.URL.Path, "/artifacts") && strings.HasPrefix(r.URL.Path, "/v3/jobs/"):
		s.update(w, r)
	case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/artifacts/search"):
		s.search(w, r)
	default:
		s.fail("unexpected request %s %s", r.Method, r.URL)
		http.NotFound(w, r)
	}
}

type batch struct {
	Artifacts []struct {
		Path      string `json:"path"`
		FileSize  int64  `json:"file_size"`
		Sha256Sum string `json:"sha256sum"`
	} `json:"artifacts"`
}

type action struct {
	URL        string `json:"url,omitempty"`
	Method     string `json:"method"`
	Path       string `json:"path,omitempty"`
	FileInput  string `json:"file_input,omitempty"`
	PartNumber int    `json:"part_number,omitempty"`
}

type instructions struct {
	Action  action            `json:"action"`
	Actions []action          `json:"actions,omitempty"`
	Data    map[string]string `json:"data,omitempty"`
}

func (s *stub) create(w http.ResponseWriter, r *http.Request) {
	var b batch
	if err := json.NewDecoder(r.Body).Decode(&b); err != nil {
		s.fail("batch.create: %v", err)
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	resp := struct {
		ID          string                   `json:"id"`
		ArtifactIDs []string                 `json:"artifact_ids"`
		Per         map[string]*instructions `json:"per_artifact_instructions"`
	}{ID: randomHex(8), Per: map[string]*instructions{}}
	for _, a := range b.Artifacts {
		id := randomHex(8)
		prefix := "jobs/" + id + "/"
		art := &stubArtifact{ID: id, Path: a.Path, Key: prefix + a.Path, Size: a.FileSize, Sha256: a.Sha256Sum}
		var in instructions
		switch s.form {
		case FormPOST:
			// The key is the one place the agent interpolates.
			data := s.h.signer.postPolicy(bucket, prefix, a.FileSize, presignFor)
			data["key"] = prefix + "${artifact:path}"
			in = instructions{Action: action{URL: "http://" + s.h.signer.host, Method: http.MethodPost, Path: "/" + bucket, FileInput: "file"}, Data: data}
		case FormPUT:
			in = instructions{Actions: []action{{
				URL: s.h.signer.presign(http.MethodPut, "/"+bucket+"/"+art.Key, nil, presignFor), Method: http.MethodPut, PartNumber: 1,
			}}}
		case FormMultipart:
			uploadID, err := s.h.createMultipart(r.Context(), art.Key)
			if err != nil {
				s.fail("batch.create: %v", err)
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			art.UploadID = uploadID
			parts := max(1, int(a.FileSize/partSize))
			for n := 1; n <= parts; n++ {
				q := url.Values{"partNumber": {strconv.Itoa(n)}, "uploadId": {uploadID}}
				in.Actions = append(in.Actions, action{
					URL: s.h.signer.presign(http.MethodPut, "/"+bucket+"/"+art.Key, q, presignFor), Method: http.MethodPut, PartNumber: n,
				})
			}
		}
		s.mu.Lock()
		s.artifacts[id] = art
		s.mu.Unlock()
		resp.ArtifactIDs = append(resp.ArtifactIDs, id)
		resp.Per[id] = &in
	}
	writeJSON(w, http.StatusCreated, resp)
}

func (s *stub) update(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Artifacts []struct {
			ID             string          `json:"id"`
			State          string          `json:"state"`
			MultipartETags []completedPart `json:"multipart_etags"`
		} `json:"artifacts"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		s.fail("batch.update: %v", err)
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	for _, u := range req.Artifacts {
		s.mu.Lock()
		art := s.artifacts[u.ID]
		s.mu.Unlock()
		if art == nil {
			s.fail("batch.update: unknown artifact %s", u.ID)
			continue
		}
		if u.State != "finished" {
			s.fail("batch.update: %s is %s", art.Path, u.State)
			continue
		}
		if art.UploadID != "" && !art.Finished {
			if err := s.h.completeMultipart(r.Context(), art.Key, art.UploadID, u.MultipartETags); err != nil {
				s.fail("batch.update: %v", err)
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
		}
		s.mu.Lock()
		art.Finished = true
		s.mu.Unlock()
	}
	writeJSON(w, http.StatusOK, map[string]any{})
}

func (s *stub) search(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query().Get("query")
	var out []map[string]any
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, a := range s.artifacts {
		if !a.Finished || (query != "" && query != a.Path) {
			continue
		}
		out = append(out, map[string]any{
			"id": a.ID, "path": a.Path, "file_size": a.Size, "sha256sum": a.Sha256,
			"url": s.h.signer.presign(http.MethodGet, "/"+bucket+"/"+a.Key, nil, presignFor),
		})
	}
	if out == nil {
		out = []map[string]any{}
	}
	writeJSON(w, http.StatusOK, out)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
