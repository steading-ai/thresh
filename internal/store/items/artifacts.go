package items

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"

	"github.com/steading-ai/thresh/internal/domain/artifact"
	"github.com/steading-ai/thresh/internal/pipeline"
	"github.com/steading-ai/thresh/internal/store"
)

// Artifact is one artifact: `BUILD#<buildID>` / `ARTIFACT#<artifactID>`,
// in its build's partition, because a search reads a whole build's.
type Artifact struct {
	ID                string `dynamodbav:"id"`
	BuildID           string `dynamodbav:"build_id"`
	JobID             string `dynamodbav:"job_id"`
	StepID            string `dynamodbav:"step_id"`
	BatchID           string `dynamodbav:"batch_id"`
	Path              string `dynamodbav:"path"`
	AbsolutePath      string `dynamodbav:"absolute_path,omitempty"`
	FileSize          int64  `dynamodbav:"file_size"`
	Sha1Sum           string `dynamodbav:"sha1sum,omitempty"`
	Sha256Sum         string `dynamodbav:"sha256sum,omitempty"`
	ContentType       string `dynamodbav:"content_type,omitempty"`
	UploadDestination string `dynamodbav:"upload_destination,omitempty"`
	URL               string `dynamodbav:"url,omitempty"`
	State             string `dynamodbav:"state"`
	CreatedAt         string `dynamodbav:"created_at"`
	// ObjectKey is a Buildkite-hosted artifact's storage object, and
	// UploadID and Parts its multipart upload's.
	ObjectKey string `dynamodbav:"object_key,omitempty"`
	UploadID  string `dynamodbav:"upload_id,omitempty"`
	Parts     int    `dynamodbav:"parts,omitempty"`
}

// ArtifactKey is the key of build buildID's artifact id.
func ArtifactKey(buildID, id string) store.Key {
	return store.Key{PK: "BUILD#" + buildID, SK: "ARTIFACT#" + id}
}

// Key implements Keyed.
func (a Artifact) Key() store.Key { return ArtifactKey(a.BuildID, a.ID) }

// ArtifactBatch is one artifacts.batch.create: `BUILD#<buildID>` /
// `ARTIFACTBATCH#<batchID>`, keyed by the agent's batch ID so a repeat
// finds it.
type ArtifactBatch struct {
	ID      string `dynamodbav:"id"`
	BuildID string `dynamodbav:"build_id"`
	JobID   string `dynamodbav:"job_id"`
	// Hash identifies the request.
	Hash        string   `dynamodbav:"hash"`
	ArtifactIDs []string `dynamodbav:"artifact_ids"`
}

// ArtifactBatchKey is the key of build buildID's batch id.
func ArtifactBatchKey(buildID, id string) store.Key {
	return store.Key{PK: "BUILD#" + buildID, SK: "ARTIFACTBATCH#" + id}
}

// Key implements Keyed.
func (b ArtifactBatch) Key() store.Key { return ArtifactBatchKey(b.BuildID, b.ID) }

// Artifacts implements artifact.Store.
type Artifacts struct {
	Table *store.Table
}

var _ artifact.Store = Artifacts{}

// lookup reads the item at key into a T, or an error wrapping
// artifact.ErrNotFound.
func lookup[T any](ctx context.Context, t *store.Table, key store.Key) (T, error) {
	it, err := t.Get(ctx, key, true)
	if errors.Is(err, store.ErrNotFound) {
		var zero T
		return zero, fmt.Errorf("items: %s: %w", key, artifact.ErrNotFound)
	}
	if err != nil {
		var zero T
		return zero, err
	}
	return Decode[T](it)
}

// Job implements artifact.Store.
func (a Artifacts) Job(ctx context.Context, id string) (artifact.Job, error) {
	j, err := lookup[Job](ctx, a.Table, JobKey(id))
	if err != nil {
		return artifact.Job{}, err
	}
	return artifact.Job{ID: j.ID, BuildID: j.BuildID, StepID: j.StepID, EnvID: j.EnvID, RetriedBy: j.RetriedBy}, nil
}

// ParentBuild implements artifact.Store.
func (a Artifacts) ParentBuild(ctx context.Context, buildID string) (string, error) {
	b, err := lookup[Build](ctx, a.Table, BuildKey(buildID))
	return b.TriggeredFromBuild, err
}

// EnvJob implements artifact.Store.
func (a Artifacts) EnvJob(ctx context.Context, envID string) (string, error) {
	e, err := lookup[Environment](ctx, a.Table, EnvironmentKey(envID))
	if err != nil {
		return "", err
	}
	if e.JobID == "" {
		return "", fmt.Errorf("items: environment %s holds no job: %w", envID, artifact.ErrNotFound)
	}
	return e.JobID, nil
}

// Batch implements artifact.Store.
func (a Artifacts) Batch(ctx context.Context, buildID, batchID string) (artifact.Batch, []artifact.Artifact, error) {
	b, err := lookup[ArtifactBatch](ctx, a.Table, ArtifactBatchKey(buildID, batchID))
	if err != nil {
		return artifact.Batch{}, nil, err
	}
	as := make([]artifact.Artifact, len(b.ArtifactIDs))
	for i, id := range b.ArtifactIDs {
		if as[i], err = a.Artifact(ctx, buildID, id); err != nil {
			return artifact.Batch{}, nil, err
		}
	}
	return artifact.Batch{ID: b.ID, BuildID: b.BuildID, JobID: b.JobID, Hash: b.Hash, ArtifactIDs: b.ArtifactIDs}, as, nil
}

// CreateBatch implements artifact.Store: the batch and its artifacts in
// one transaction, the batch conditioned on not existing.
func (a Artifacts) CreateBatch(ctx context.Context, b artifact.Batch, as []artifact.Artifact) error {
	it, err := Encode(ArtifactBatch{ID: b.ID, BuildID: b.BuildID, JobID: b.JobID, Hash: b.Hash, ArtifactIDs: b.ArtifactIDs})
	if err != nil {
		return err
	}
	absent := expression.AttributeNotExists(expression.Name("pk"))
	tx := (&store.Tx{}).Put(it, absent)
	for _, x := range as {
		ai, err := Encode(fromArtifact(x))
		if err != nil {
			return err
		}
		tx.Put(ai, absent)
	}
	err = a.Table.Write(ctx, tx)
	var txErr *store.TxError
	if errors.As(err, &txErr) && txErr.Index == 0 && txErr.Code == store.CodeConditionalCheckFailed {
		return fmt.Errorf("items: batch %s: %w", b.ID, artifact.ErrExists)
	}
	return err
}

// Artifact implements artifact.Store.
func (a Artifacts) Artifact(ctx context.Context, buildID, id string) (artifact.Artifact, error) {
	x, err := lookup[Artifact](ctx, a.Table, ArtifactKey(buildID, id))
	if err != nil {
		return artifact.Artifact{}, err
	}
	return x.domain()
}

// SetState implements artifact.Store.
func (a Artifacts) SetState(ctx context.Context, buildID, id string, s artifact.State) error {
	_, err := a.Table.Update(ctx, ArtifactKey(buildID, id),
		expression.Set(expression.Name("state"), expression.Value(string(s))),
		expression.Name("state").Equal(expression.Value(string(artifact.New))))
	var cond *store.ConditionError
	switch {
	case errors.As(err, &cond):
		return fmt.Errorf("items: artifact %s: %w", id, artifact.ErrStale)
	case errors.Is(err, store.ErrNotFound):
		return fmt.Errorf("items: artifact %s: %w", id, artifact.ErrNotFound)
	}
	return err
}

// Artifacts implements artifact.Store.
func (a Artifacts) Artifacts(ctx context.Context, buildID string) ([]artifact.Artifact, error) {
	its, err := a.Table.Range(ctx, "BUILD#"+buildID, "ARTIFACT#")
	if err != nil {
		return nil, err
	}
	out := make([]artifact.Artifact, 0, len(its))
	for _, it := range its {
		x, err := Decode[Artifact](it)
		if err != nil {
			return nil, err
		}
		d, err := x.domain()
		if err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, nil
}

// Steps implements artifact.Store.
func (a Artifacts) Steps(ctx context.Context, buildID string) ([]artifact.Step, error) {
	its, err := a.Table.Range(ctx, "BUILD#"+buildID, "STEP#")
	if err != nil {
		return nil, err
	}
	out := make([]artifact.Step, 0, len(its))
	for _, it := range its {
		st, err := Decode[Step](it)
		if err != nil {
			return nil, err
		}
		var def pipeline.Step
		if err := json.Unmarshal([]byte(st.Definition), &def); err != nil {
			return nil, fmt.Errorf("items: step %s: %w", st.ID, err)
		}
		out = append(out, artifact.Step{ID: st.ID, Key: def.Key, Label: def.Label})
	}
	return out, nil
}

// Jobs implements artifact.Store.
func (a Artifacts) Jobs(ctx context.Context, ids []string) (map[string]artifact.Job, error) {
	out := map[string]artifact.Job{}
	for _, id := range ids {
		j, err := a.Job(ctx, id)
		if errors.Is(err, artifact.ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		out[id] = j
	}
	return out, nil
}

func fromArtifact(a artifact.Artifact) Artifact {
	return Artifact{
		ID: a.ID, BuildID: a.BuildID, JobID: a.JobID, StepID: a.StepID, BatchID: a.BatchID,
		Path: a.Path, AbsolutePath: a.AbsolutePath, FileSize: a.FileSize,
		Sha1Sum: a.Sha1Sum, Sha256Sum: a.Sha256Sum, ContentType: a.ContentType,
		UploadDestination: a.UploadDestination, URL: a.URL, State: string(a.State), CreatedAt: Time(a.CreatedAt),
		ObjectKey: a.Key, UploadID: a.UploadID, Parts: a.Parts,
	}
}

func (a Artifact) domain() (artifact.Artifact, error) {
	created, err := time.Parse(time.RFC3339, a.CreatedAt)
	if err != nil {
		return artifact.Artifact{}, fmt.Errorf("items: artifact %s: %w", a.ID, err)
	}
	return artifact.Artifact{
		ID: a.ID, BuildID: a.BuildID, JobID: a.JobID, StepID: a.StepID, BatchID: a.BatchID,
		Path: a.Path, AbsolutePath: a.AbsolutePath, FileSize: a.FileSize,
		Sha1Sum: a.Sha1Sum, Sha256Sum: a.Sha256Sum, ContentType: a.ContentType,
		UploadDestination: a.UploadDestination, URL: a.URL, State: artifact.State(a.State), CreatedAt: created,
		Key: a.ObjectKey, UploadID: a.UploadID, Parts: a.Parts,
	}, nil
}
