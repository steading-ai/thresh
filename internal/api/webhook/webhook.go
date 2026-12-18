// Package webhook receives GitHub's webhook deliveries at Path and submits
// a build of each pipeline a push or a pull request's new commits build
// (docs/webhooks.md). A delivery is verified against the webhook's secret
// before anything reads it, and a redelivery builds nothing again.
package webhook

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/steading-ai/workshop/idempotency"
	"github.com/steading-ai/workshop/log"

	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/secret"
	"github.com/steading-ai/thresh/internal/pipeline"
)

// Path is where GitHub delivers.
const Path = "/webhooks/github"

// SecretParameter is the SSM parameter holding the webhook's secret.
const SecretParameter = "/thresh/webhooks/github"

// MaxBody is the largest delivery the handler reads, GitHub's own cap on
// a payload (https://docs.github.com/en/webhooks/webhook-events-and-payloads).
const MaxBody = 25 << 20

// Principal is who a delivery's receipts are scoped to.
const Principal = "github"

// ReceiptTTL is how long a delivery's receipts are kept: longer than the
// three days GitHub keeps a delivery to redeliver
// (https://docs.github.com/en/webhooks/testing-and-troubleshooting-webhooks/redelivering-webhooks).
const ReceiptTTL = 4 * 24 * time.Hour

// Submitter creates builds: *build.Submitter.
type Submitter interface {
	Submit(ctx context.Context, s build.Submission) (build.Submitted, error)
}

// Pipelines lists every pipeline: items.Config.
type Pipelines interface {
	Pipelines(ctx context.Context) ([]config.Pipeline, error)
}

// Secrets reads the webhook's secret: secrets.Store.
type Secrets interface {
	Get(ctx context.Context, name string) (string, error)
}

// Handler serves Path.
type Handler struct {
	Secrets   Secrets
	Pipelines Pipelines
	Submitter Submitter
	// Receipts keep one receipt per delivery and pipeline, so a
	// redelivery answers the builds the first delivery submitted.
	Receipts idempotency.Store
	Log      *log.Logger
	Now      func() time.Time
}

// Built is one build a delivery submitted, or would have.
type Built struct {
	PipelineSlug string `json:"pipeline_slug"`
	BuildID      string `json:"build_id,omitempty"`
	Number       uint64 `json:"number,omitempty"`
	// Error is why the pipeline refused the build, when it did.
	Error string `json:"error,omitempty"`
}

// Response is the body of an accepted delivery.
type Response struct {
	Builds []Built `json:"builds"`
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	ctx := r.Context()
	body, err := io.ReadAll(io.LimitReader(r.Body, MaxBody+1))
	switch {
	case err != nil:
		http.Error(w, "reading the delivery failed", http.StatusBadRequest)
		return
	case len(body) > MaxBody:
		http.Error(w, "the delivery is larger than GitHub sends", http.StatusRequestEntityTooLarge)
		return
	}
	key, err := h.Secrets.Get(ctx, SecretParameter)
	switch {
	case errors.Is(err, secret.ErrNotFound):
		h.log(ctx, "webhook secret isn't set", "parameter", SecretParameter)
		http.Error(w, "the delivery isn't signed with the webhook's secret", http.StatusUnauthorized)
		return
	case err != nil:
		h.log(ctx, "reading the webhook secret failed", "error", err.Error())
		http.Error(w, "reading the webhook's secret failed", http.StatusInternalServerError)
		return
	}
	if !Verify([]byte(key), body, r.Header.Get("X-Hub-Signature-256")) {
		http.Error(w, "the delivery isn't signed with the webhook's secret", http.StatusUnauthorized)
		return
	}
	event, delivery := r.Header.Get("X-GitHub-Event"), r.Header.Get("X-GitHub-Delivery")
	if event == "ping" {
		w.WriteHeader(http.StatusOK)
		return
	}
	if delivery == "" {
		http.Error(w, "the delivery has no X-GitHub-Delivery", http.StatusBadRequest)
		return
	}
	trigger, ok, err := Parse(event, body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	resp := Response{Builds: []Built{}}
	if ok {
		if resp.Builds, err = h.submit(ctx, delivery, body, trigger); err != nil {
			h.log(ctx, "submitting a delivery's builds failed", "delivery", delivery, "error", err.Error())
			http.Error(w, "submitting the builds failed; redeliver to retry", http.StatusInternalServerError)
			return
		}
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	_ = json.NewEncoder(w).Encode(resp)
}

// Verify reports whether signature, an X-Hub-Signature-256 value, is
// body's HMAC-SHA-256 under key
// (https://docs.github.com/en/webhooks/using-webhooks/validating-webhook-deliveries).
func Verify(key, body []byte, signature string) bool {
	hexSum, ok := strings.CutPrefix(signature, "sha256=")
	if !ok || len(key) == 0 {
		return false
	}
	got, err := hex.DecodeString(hexSum)
	if err != nil {
		return false
	}
	m := hmac.New(sha256.New, key)
	m.Write(body)
	return hmac.Equal(got, m.Sum(nil))
}

// submit submits t's build of each pipeline of its repository, once per
// delivery: a pipeline whose receipt for delivery exists answers the
// build it records.
func (h *Handler) submit(ctx context.Context, delivery string, body []byte, t Trigger) ([]Built, error) {
	all, err := h.Pipelines.Pipelines(ctx)
	if err != nil {
		return nil, err
	}
	hash := sha256.Sum256(body)
	built := []Built{}
	for _, p := range all {
		if !SameRepository(p.Repository, t.Repositories...) {
			continue
		}
		key := idempotency.Key{Principal: Principal, Procedure: Path, RequestID: delivery + "/" + p.ID}
		b, err := h.once(ctx, key, hash, p, t)
		if err != nil {
			return nil, fmt.Errorf("pipeline %s: %w", p.Slug, err)
		}
		built = append(built, b)
	}
	return built, nil
}

// once submits t's build of p unless key's receipt records one.
func (h *Handler) once(ctx context.Context, key idempotency.Key, hash [32]byte, p config.Pipeline, t Trigger) (Built, error) {
	if b, ok, err := h.recorded(ctx, key, hash); ok || err != nil {
		return b, err
	}
	out := Built{PipelineSlug: p.Slug}
	_, err := h.Submitter.Submit(ctx, build.Submission{
		PipelineSlug: p.Slug, Commit: t.Commit, Branch: t.Branch, Message: t.Message, Env: t.Env, Source: build.SourceWebhook,
		Receipt: func(c build.Created) (idempotency.Write, error) {
			out.BuildID, out.Number = c.Build.ID, c.Number
			resp, err := json.Marshal(out)
			if err != nil {
				return nil, err
			}
			return h.Receipts.ReceiptWrite(key, hash, resp, h.now().Add(ReceiptTTL))
		},
	})
	var (
		perr  *pipeline.Error
		perrs pipeline.Errors
	)
	switch {
	case err == nil:
		return out, nil
	case errors.Is(err, build.ErrUnsupported), errors.As(err, &perr), errors.As(err, &perrs), errors.Is(err, config.ErrNotFound):
		// The pipeline refuses this build whenever it is delivered, or
		// was deleted since it was listed.
		return Built{PipelineSlug: p.Slug, Error: err.Error()}, nil
	}
	// A concurrent delivery may have committed the receipt first.
	b, ok, lerr := h.recorded(ctx, key, hash)
	switch {
	case ok:
		return b, nil
	case lerr != nil:
		return Built{}, errors.Join(err, lerr)
	}
	return Built{}, err
}

// recorded returns the build key's receipt records, if it has one.
func (h *Handler) recorded(ctx context.Context, key idempotency.Key, hash [32]byte) (Built, bool, error) {
	r, ok, err := h.Receipts.Lookup(ctx, key)
	if err != nil || !ok {
		return Built{}, false, err
	}
	if r.Hash != hash {
		return Built{}, false, fmt.Errorf("delivery %s was received before with another body", key.RequestID)
	}
	var b Built
	if err := json.Unmarshal(r.Response, &b); err != nil {
		return Built{}, false, fmt.Errorf("receipt of delivery %s: %w", key.RequestID, err)
	}
	return b, true, nil
}

func (h *Handler) now() time.Time {
	if h.Now != nil {
		return h.Now()
	}
	return time.Now()
}

func (h *Handler) log(ctx context.Context, msg string, kv ...any) {
	if h.Log != nil {
		h.Log.Warn(ctx, msg, kv...)
	}
}
