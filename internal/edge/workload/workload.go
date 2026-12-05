// Package workload serves a job's AWS credentials to the AWS SDKs'
// container credential provider, at GET /env/credentials, authenticated
// by the job token (docs/security.md "Workload identity", R28).
package workload

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/steading-ai/workshop/log"

	"github.com/steading-ai/thresh/internal/creds/workload"
	"github.com/steading-ai/thresh/internal/edge"
)

// Path is the endpoint's path, at the origin's root.
const Path = "/env/credentials"

// Issuer issues a job's session: *workload.Issuer.
type Issuer interface {
	IssueFor(ctx context.Context, j workload.Job) (workload.Session, error)
}

// Options configures the handler.
type Options struct {
	Jobs   workload.Jobs
	Issuer Issuer
	// Log receives failures; log.New("edge.workload") when nil.
	Log *log.Logger
}

// The messages the handler answers with.
const (
	MsgNotEnabled = "this job's queue gives its jobs no AWS credentials"
	MsgInternal   = "internal error"
)

// Messages lists the message constants, for the suffix spec.
var Messages = []string{MsgNotEnabled, MsgInternal}

type handler struct {
	o   Options
	log *log.Logger
}

// Register registers the endpoint on rt. Only a job token reaches it, so
// a job's credentials end when its token is revoked.
func Register(rt *edge.Router, o Options) {
	h := &handler{o: o, log: o.Log}
	if h.log == nil {
		h.log = log.New("edge.workload")
	}
	rt.RegisterRoot("thresh.workload_credentials", http.MethodGet, Path, []edge.CredKind{edge.JobAccessToken}, h)
}

// credentials is the container credential provider's JSON shape
// (https://docs.aws.amazon.com/sdkref/latest/guide/feature-container-credentials.html).
type credentials struct {
	AccessKeyID     string `json:"AccessKeyId"`
	SecretAccessKey string `json:"SecretAccessKey"`
	Token           string `json:"Token"`
	Expiration      string `json:"Expiration"`
}

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	p, _ := edge.PrincipalOf(r)
	j, enabled, err := h.o.Jobs.WorkloadJob(r.Context(), p.JobID)
	if err == nil && !enabled {
		edge.WriteError(w, http.StatusForbidden, MsgNotEnabled)
		return
	}
	if err != nil {
		h.fail(w, r, p.JobID, err)
		return
	}
	s, err := h.o.Issuer.IssueFor(r.Context(), j)
	if err != nil {
		h.fail(w, r, p.JobID, err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(credentials{
		AccessKeyID: s.AccessKeyID, SecretAccessKey: s.SecretAccessKey, Token: s.SessionToken,
		Expiration: s.Expiration.UTC().Format(time.RFC3339),
	})
}

// fail answers an error that names no credential: a job the token names
// but the store doesn't hold, or a failure to read it or issue its
// session.
func (h *handler) fail(w http.ResponseWriter, r *http.Request, jobID string, err error) {
	if errors.Is(err, workload.ErrNotFound) {
		edge.WriteError(w, http.StatusForbidden, MsgNotEnabled)
		return
	}
	h.log.Error(r.Context(), "workload: credentials failed", "job_id", jobID, "error", err.Error())
	edge.WriteError(w, http.StatusInternalServerError, MsgInternal)
}
