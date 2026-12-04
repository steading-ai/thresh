package artifact

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"
)

// NewArtifact is one artifact of a create, as the agent describes it.
type NewArtifact struct {
	Path         string
	AbsolutePath string
	FileSize     int64
	Sha1Sum      string
	Sha256Sum    string
	ContentType  string
	URL          string
}

// CreateRequest is one artifacts.batch.create.
type CreateRequest struct {
	BatchID           string
	Artifacts         []NewArtifact
	UploadDestination string
	// MultipartSupported is whether the agent takes multipart
	// instructions.
	MultipartSupported bool
}

// PartAction is the presigned PUT of one part.
type PartAction struct {
	Number int
	URL    string
}

// Instructions say how the agent uploads one artifact: a form, or parts.
type Instructions struct {
	Form  *Form
	Parts []PartAction
}

// Created is a create's answer: the artifacts' IDs in request order, and
// the instructions of each Buildkite-hosted one, presigned afresh for
// each answer.
type Created struct {
	BatchID      string
	ArtifactIDs  []string
	Instructions map[string]Instructions
}

// Create records the batch's artifacts for job jobID and answers how to
// upload each (docs/specs/009-artifacts.md "artifacts.batch.create"). The
// batch ID is its idempotency key: a repeat answers the recorded
// artifacts with fresh instructions, and a repeat with other artifacts is
// refused with ErrConflict.
func (s *Service) Create(ctx context.Context, c Caller, jobID string, r CreateRequest) (Created, error) {
	if err := validate(r); err != nil {
		return Created{}, err
	}
	j, err := s.job(ctx, c, jobID)
	if err != nil {
		return Created{}, err
	}
	hash, err := hashOf(r)
	if err != nil {
		return Created{}, err
	}
	if out, err := s.replay(ctx, j, r.BatchID, hash); !errors.Is(err, ErrNotFound) {
		return out, err
	}

	b := Batch{ID: r.BatchID, BuildID: j.BuildID, JobID: j.ID, Hash: hash}
	as := make([]Artifact, len(r.Artifacts))
	now := s.now().UTC()
	for i, n := range r.Artifacts {
		a := Artifact{
			ID: s.newID(), BuildID: j.BuildID, JobID: j.ID, StepID: j.StepID, BatchID: r.BatchID,
			Path: n.Path, AbsolutePath: n.AbsolutePath, FileSize: n.FileSize,
			Sha1Sum: n.Sha1Sum, Sha256Sum: n.Sha256Sum, ContentType: n.ContentType,
			UploadDestination: r.UploadDestination, State: New, CreatedAt: now,
		}
		if a.Hosted() {
			a.Key = Key(a.BuildID, a.JobID, a.ID)
			if r.MultipartSupported && a.FileSize > s.threshold() {
				if a.UploadID, err = s.Storage.CreateMultipart(ctx, a.Key, a.ContentType); err != nil {
					s.abandon(ctx, as[:i])
					return Created{}, err
				}
				a.Parts = s.parts(a.FileSize)
			}
		} else {
			a.URL = n.URL
		}
		as[i] = a
		b.ArtifactIDs = append(b.ArtifactIDs, a.ID)
	}
	if err := s.Store.CreateBatch(ctx, b, as); err != nil {
		// Only a batch another create recorded first proves these uploads
		// unrecorded; after any other failure the batch may be written, and
		// a repeat answers its uploads again.
		if errors.Is(err, ErrExists) {
			s.abandon(ctx, as)
			return s.replay(ctx, j, r.BatchID, hash)
		}
		return Created{}, err
	}
	return s.created(ctx, b, as)
}

// replay answers a batch already recorded, or ErrNotFound when it isn't.
func (s *Service) replay(ctx context.Context, j Job, batchID, hash string) (Created, error) {
	b, as, err := s.Store.Batch(ctx, j.BuildID, batchID)
	if err != nil {
		return Created{}, err
	}
	if b.JobID != j.ID || b.Hash != hash {
		return Created{}, fmt.Errorf("%w: batch %s was created with other artifacts", ErrConflict, batchID)
	}
	return s.created(ctx, b, as)
}

// abandon aborts the multipart uploads of artifacts that weren't
// recorded. A failure, or an upload never abandoned because the create
// failed, is left to the bucket's rule that aborts incomplete uploads.
func (s *Service) abandon(ctx context.Context, as []Artifact) {
	for _, a := range as {
		if a.UploadID != "" {
			_ = s.Storage.Abort(ctx, a.Key, a.UploadID)
		}
	}
}

func (s *Service) created(ctx context.Context, b Batch, as []Artifact) (Created, error) {
	out := Created{BatchID: b.ID, ArtifactIDs: b.ArtifactIDs, Instructions: map[string]Instructions{}}
	for _, a := range as {
		if !a.Hosted() {
			continue
		}
		var in Instructions
		if a.UploadID == "" {
			f, err := s.Storage.PostForm(ctx, a.Key, a.ContentType, a.FileSize)
			if err != nil {
				return Created{}, err
			}
			in.Form = &f
		} else {
			for n := 1; n <= a.Parts; n++ {
				u, err := s.Storage.PartURL(ctx, a.Key, a.UploadID, n, PartLen(a.FileSize, a.Parts, n))
				if err != nil {
					return Created{}, err
				}
				in.Parts = append(in.Parts, PartAction{Number: n, URL: u})
			}
		}
		out.Instructions[a.ID] = in
	}
	return out, nil
}

// Limits on what a create's strings hold, so every request the store or
// storage would fail on is refused as invalid, which the agent doesn't
// retry, instead of failing as a server error, which it does.
const (
	maxID   = 128
	maxPath = 1024
	maxURL  = 4096
	maxType = 255
	maxSum  = 128
)

// validate refuses a create Thresh won't record. A custom destination
// must be one the agent uploads to itself (docs/specs/009-artifacts.md
// "Custom destinations"), so a search never hands another job a URL
// that only a custom upload's agent could have meant.
func validate(r CreateRequest) error {
	switch {
	case r.BatchID == "" || len(r.BatchID) > maxID || !ascii(r.BatchID):
		return fmt.Errorf("%w: the batch id must be 1 to %d printable ASCII bytes", ErrInvalid, maxID)
	case len(r.Artifacts) == 0 || len(r.Artifacts) > MaxBatch:
		return fmt.Errorf("%w: a batch holds 1 to %d artifacts, not %d", ErrInvalid, MaxBatch, len(r.Artifacts))
	case r.UploadDestination != "" && !custom(r.UploadDestination):
		return fmt.Errorf("%w: %q is no destination the agent uploads to", ErrInvalid, r.UploadDestination)
	}
	for i, a := range r.Artifacts {
		switch {
		case a.Path == "" || len(a.Path) > maxPath || len(a.AbsolutePath) > maxPath:
			return fmt.Errorf("%w: artifact %d's paths must be 1 to %d bytes", ErrInvalid, i, maxPath)
		case a.FileSize < 0 || a.FileSize > MaxSize:
			return fmt.Errorf("%w: artifact %s is %d bytes; the most is %d", ErrInvalid, a.Path, a.FileSize, int64(MaxSize))
		case r.UploadDestination == "" && !r.MultipartSupported && a.FileSize > MaxFormSize:
			return fmt.Errorf("%w: artifact %s is over %d bytes, the most a form uploads, and the agent takes no parts", ErrInvalid, a.Path, int64(MaxFormSize))
		case len(a.ContentType) > maxType || !ascii(a.ContentType):
			return fmt.Errorf("%w: artifact %s's content type must be at most %d printable ASCII bytes", ErrInvalid, a.Path, maxType)
		case len(a.Sha1Sum) > maxSum || len(a.Sha256Sum) > maxSum || len(a.URL) > maxURL:
			return fmt.Errorf("%w: artifact %s's sums or URL are too long", ErrInvalid, a.Path)
		}
	}
	return nil
}

// ascii reports whether v holds only printable ASCII, which a header
// value and a key both take.
func ascii(v string) bool {
	return !strings.ContainsFunc(v, func(r rune) bool { return r < ' ' || r > '~' })
}

// custom reports whether destination is a custom destination the agent
// uploads to: s3://, gs://, rt://, or an Azure Blob URL whose path names
// a container followed by "/", as the agent's parser requires.
func custom(destination string) bool {
	for _, scheme := range []string{"s3://", "gs://", "rt://"} {
		if strings.HasPrefix(destination, scheme) && len(destination) > len(scheme) {
			return true
		}
	}
	u, err := url.Parse(destination)
	return err == nil && u.Scheme == "https" && strings.HasSuffix(u.Hostname(), ".blob.core.windows.net") &&
		strings.Index(strings.TrimPrefix(u.Path, "/"), "/") > 0
}

// hashOf identifies a create's request. encoding/json writes a struct's
// fields in order, so equal requests hash alike.
func hashOf(r CreateRequest) (string, error) {
	b, err := json.Marshal(r)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), nil
}
