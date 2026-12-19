// Package artifact is the artifact record and its use cases: creating a
// job's artifacts in batches, recording their terminal states, and
// searching a build's artifacts (docs/specs/009-artifacts.md). Thresh
// serves Buildkite-hosted storage only, through upload instructions and
// download URLs that Storage presigns; an artifact for a custom
// destination is recorded and searchable, and the agent moves its bytes
// itself.
package artifact

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"time"
)

// State is an artifact's state. Only finished artifacts are downloadable.
type State string

// The states (docs/specs/009-artifacts.md "Server-side record").
const (
	New      State = "new"
	Finished State = "finished"
	Error    State = "error"
	// Expired is a finished artifact in Thresh's storage past the
	// retention, which no record holds: a read derives it (Aged).
	Expired State = "expired"
)

// Artifact is one artifact of a job.
type Artifact struct {
	ID      string
	BuildID string
	JobID   string
	StepID  string
	// BatchID is the batch that created it.
	BatchID      string
	Path         string
	AbsolutePath string
	FileSize     int64
	Sha1Sum      string
	Sha256Sum    string
	ContentType  string
	// UploadDestination and URL are the custom destination and the URL the
	// agent computed for it; both are empty for Buildkite-hosted storage.
	UploadDestination string
	URL               string
	State             State
	CreatedAt         time.Time
	// Key is the storage object of a Buildkite-hosted artifact.
	Key string
	// UploadID and Parts are a multipart upload's ID and part count; a
	// form upload has neither.
	UploadID string
	Parts    int
}

// Hosted reports whether its bytes are in Thresh's storage.
func (a Artifact) Hosted() bool { return a.UploadDestination == "" }

// Aged returns a as a read at now sees it: Expired when it is a finished
// artifact in Thresh's storage created retention or longer before now,
// whose object the storage's lifecycle rule deletes
// (internal/infra/defs, Artifacts). Its record is created before its
// upload, so it reads as expired before its object can be gone. A
// retention of zero keeps every artifact.
func Aged(a Artifact, retention time.Duration, now time.Time) Artifact {
	if retention > 0 && a.Hosted() && a.State == Finished && !now.Before(a.CreatedAt.Add(retention)) {
		a.State = Expired
	}
	return a
}

// Batch is one artifacts.batch.create, keyed by the agent's batch ID.
type Batch struct {
	ID      string
	BuildID string
	JobID   string
	// Hash identifies the request, so a repeat that differs is refused.
	Hash string
	// ArtifactIDs are the created artifacts, in request order.
	ArtifactIDs []string
}

// Job is what the use cases read of a job.
type Job struct {
	ID      string
	BuildID string
	StepID  string
	EnvID   string
	// RetriedBy is the attempt that retries it, once one does.
	RetriedBy string
}

// Step is what a search's scope matches of a step.
type Step struct {
	ID    string
	Key   string
	Label string
}

// Part is a multipart upload's part, as the agent reports it.
type Part struct {
	Number int
	ETag   string
}

// Form is a presigned form upload: the URL to post to and its fields.
type Form struct {
	URL    string
	Fields map[string]string
}

// Errors the use cases return.
var (
	// ErrNotFound: no such job, batch or artifact.
	ErrNotFound = errors.New("artifact: not found")
	// ErrForbidden: the job, artifact or build isn't the caller's to
	// reach (docs/security.md "Isolation").
	ErrForbidden = errors.New("artifact: not reachable by this credential")
	// ErrInvalid: the request breaks the protocol or a limit.
	ErrInvalid = errors.New("artifact: invalid request")
	// ErrConflict: a batch ID repeated with other artifacts, or a state
	// an artifact can't move to.
	ErrConflict = errors.New("artifact: conflict")
	// ErrExists: the batch is already recorded.
	ErrExists = errors.New("artifact: batch exists")
	// ErrStale: the artifact isn't new any more.
	ErrStale = errors.New("artifact: state changed")
	// ErrNoUpload: the multipart upload was completed or aborted.
	ErrNoUpload = errors.New("artifact: no such multipart upload")
)

// Store keeps artifacts: items.Artifacts.
type Store interface {
	// Job returns an error wrapping ErrNotFound when there is none.
	Job(ctx context.Context, id string) (Job, error)
	// EnvJob returns the job environment envID holds.
	EnvJob(ctx context.Context, envID string) (string, error)
	// Batch returns the batch and its artifacts, in request order, or an
	// error wrapping ErrNotFound.
	Batch(ctx context.Context, buildID, batchID string) (Batch, []Artifact, error)
	// CreateBatch writes the batch and its artifacts in one transaction,
	// or returns an error wrapping ErrExists when the batch is recorded.
	CreateBatch(ctx context.Context, b Batch, as []Artifact) error
	// Artifact returns one artifact, or an error wrapping ErrNotFound.
	Artifact(ctx context.Context, buildID, id string) (Artifact, error)
	// SetState moves a new artifact to s, or returns an error wrapping
	// ErrStale when it isn't new.
	SetState(ctx context.Context, buildID, id string, s State) error
	// Artifacts returns every artifact of the build.
	Artifacts(ctx context.Context, buildID string) ([]Artifact, error)
	// Steps returns the build's steps.
	Steps(ctx context.Context, buildID string) ([]Step, error)
	// Jobs returns the jobs with the given IDs that exist.
	Jobs(ctx context.Context, ids []string) (map[string]Job, error)
	// ParentBuild returns the build that triggered build buildID, or ""
	// when nothing did, or an error wrapping ErrNotFound when there is no
	// such build.
	ParentBuild(ctx context.Context, buildID string) (string, error)
}

// Storage presigns uploads and downloads of artifact objects, each URL
// expiring after its configured lifetime: adapters/artifacts.Storage.
type Storage interface {
	// PostForm presigns a form upload of exactly size bytes of
	// contentType to key.
	PostForm(ctx context.Context, key, contentType string, size int64) (Form, error)
	// CreateMultipart starts a multipart upload to key and returns its ID.
	CreateMultipart(ctx context.Context, key, contentType string) (string, error)
	// PartURL presigns the PUT of part number part of the upload, which
	// must be exactly size bytes.
	PartURL(ctx context.Context, key, uploadID string, part int, size int64) (string, error)
	// Complete completes the upload from parts, or returns an error
	// wrapping ErrNoUpload when it is gone.
	Complete(ctx context.Context, key, uploadID string, parts []Part) error
	// Abort aborts the upload; one already gone is not an error.
	Abort(ctx context.Context, key, uploadID string) error
	// Size returns the size of the object at key, or an error wrapping
	// ErrNotFound when there is none.
	Size(ctx context.Context, key string) (int64, error)
	// GetURL presigns a GET of key.
	GetURL(ctx context.Context, key string) (string, error)
}

// Limits of what a create may ask for.
const (
	// MaxBatch is the most artifacts in one batch: the agent's chunk.
	MaxBatch = 30
	// MaxSize is the largest artifact, Buildkite's documented limit
	// (docs/specs/009-artifacts.md "Limits").
	MaxSize = 10 << 30
	// MinPartSize and MaxPartSize bound a multipart part
	// (https://docs.aws.amazon.com/AmazonS3/latest/userguide/qfacts.html).
	MinPartSize = 5 << 20
	MaxPartSize = 5 << 30
	// MaxFormSize is the largest form upload the agent sends.
	MaxFormSize = 5 << 30
	// DefaultThreshold is the size above which an artifact is uploaded in
	// parts, and DefaultPartSize the size each part aims at.
	DefaultThreshold = 5 << 30
	DefaultPartSize  = 64 << 20
)

// Service is the artifact use cases.
type Service struct {
	Store   Store
	Storage Storage
	// Threshold is the size above which an artifact the agent can upload
	// in parts is; DefaultThreshold when zero.
	Threshold int64
	// PartSize is the smallest part of a multipart upload but for any
	// remainder the agent spreads; DefaultPartSize when zero.
	PartSize int64
	// Retention is how long after its creation an artifact in Thresh's
	// storage can be downloaded (Aged); zero keeps every artifact.
	Retention time.Duration
	// NewID returns a new artifact ID; a random UUID when nil.
	NewID func() string
	// Now is the clock; time.Now when nil.
	Now func() time.Time
}

// Caller is who a request comes from: a job token's job, or an agent
// token's environment.
type Caller struct {
	JobID string
	EnvID string
}

// CheckConfig reports a threshold or part size the storage can't honour.
func CheckConfig(threshold, partSize int64) error {
	if threshold < MinPartSize || threshold > MaxFormSize {
		return fmt.Errorf("the multipart threshold must be from %d to %d bytes", int64(MinPartSize), int64(MaxFormSize))
	}
	// A part is under twice the part size, and must stay under S3's
	// largest part.
	if partSize < MinPartSize || partSize > MaxPartSize/2 {
		return fmt.Errorf("the part size must be from %d to %d bytes", int64(MinPartSize), int64(MaxPartSize/2))
	}
	return nil
}

func (s *Service) threshold() int64 {
	if s.Threshold > 0 {
		return s.Threshold
	}
	return DefaultThreshold
}

func (s *Service) partSize() int64 {
	if s.PartSize > 0 {
		return s.PartSize
	}
	return DefaultPartSize
}

func (s *Service) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

func (s *Service) newID() string {
	if s.NewID != nil {
		return s.NewID()
	}
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

// parts is how many parts an upload of size bytes takes: each at least
// the part size, so every part is above S3's minimum and under twice the
// part size.
func (s *Service) parts(size int64) int {
	return int(max(1, size/s.partSize()))
}

// PartLen is the length of part number part, from 1, of a size-byte file
// the agent uploads in parts pieces: floor(size/parts) bytes, and one more
// for each of the first size mod parts (docs/specs/009-artifacts.md
// "Multipart part upload").
func PartLen(size int64, parts, part int) int64 {
	n := size / int64(parts)
	if int64(part) <= size%int64(parts) {
		n++
	}
	return n
}

// job returns the caller's job jobID, or ErrForbidden when it isn't the
// caller's.
func (s *Service) job(ctx context.Context, c Caller, jobID string) (Job, error) {
	if c.JobID != "" && c.JobID != jobID {
		return Job{}, fmt.Errorf("%w: job %s", ErrForbidden, jobID)
	}
	j, err := s.Store.Job(ctx, jobID)
	if err != nil {
		return Job{}, err
	}
	if c.JobID == "" && j.EnvID != c.EnvID {
		return Job{}, fmt.Errorf("%w: job %s", ErrForbidden, jobID)
	}
	return j, nil
}

// Key is the storage object of artifact id of job jobID of build buildID.
func Key(buildID, jobID, id string) string {
	return "artifacts/" + buildID + "/" + jobID + "/" + id
}
