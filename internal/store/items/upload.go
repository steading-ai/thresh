package items

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"time"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/job"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/store"
)

// Upload is a pipeline upload: `UPLOAD#<jobID>#<uuid>` / `UPLOAD`. Keying
// it on its job as well as the agent's uuid keeps one job's uploads out
// of another's reach.
type Upload struct {
	JobID   string `dynamodbav:"job_id"`
	UUID    string `dynamodbav:"uuid"`
	BuildID string `dynamodbav:"build_id"`
	Digest  string `dynamodbav:"digest"`
	Replace bool   `dynamodbav:"replace,omitempty"`
	// Pipeline is the uploaded pipeline's JSON, gzipped.
	Pipeline   []byte            `dynamodbav:"pipeline"`
	State      build.UploadState `dynamodbav:"state"`
	Message    string            `dynamodbav:"message,omitempty"`
	AcceptedAt string            `dynamodbav:"accepted_at"`
	// Staged counts the jobs an apply wrote (build.Upload.Staged).
	Staged int `dynamodbav:"staged,omitempty"`
	// Version moves on with every write, as every entity's does, so the
	// reactor orders an upload's records.
	Version state.Version `dynamodbav:"version"`
}

// stagedBy is the attribute naming the upload whose apply wrote a step,
// job or marker item, so a later apply of the upload may overwrite the
// item and a rejection may remove it.
const stagedBy = "staged_by"

// UploadKey is the key of jobID's upload under uuid.
func UploadKey(jobID, uuid string) store.Key {
	return store.Key{PK: "UPLOAD#" + jobID + "#" + uuid, SK: EntityUpload}
}

// Key implements Keyed.
func (u Upload) Key() store.Key { return UploadKey(u.JobID, u.UUID) }

// maxUploadItem bounds an upload's compressed pipeline, under DynamoDB's
// item size limit of 400 KB with room for its other attributes
// (https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/ServiceQuotas.html).
const maxUploadItem = 350 << 10

// Uploads keeps pipeline uploads on the table: build.UploadStore.
type Uploads struct {
	Table *store.Table
	// Blobs keeps the graphs past GraphInline.
	Blobs Blobs
	// beforeCommit, when set, runs in ApplyUpload after it writes the
	// jobs and before it commits them, as a concurrent write would.
	beforeCommit func(context.Context) error
}

var _ build.UploadStore = Uploads{}

// UploadingJob implements build.UploadStore.
func (s Uploads) UploadingJob(ctx context.Context, jobID string) (build.UploadingJob, error) {
	j, err := buildGet[Job](ctx, s.Table, JobKey(jobID))
	if err != nil {
		return build.UploadingJob{}, err
	}
	at, err := parseTime(j.ScheduledAt)
	if err != nil {
		return build.UploadingJob{}, fmt.Errorf("job %s: %w", jobID, err)
	}
	return build.UploadingJob{ID: j.ID, BuildID: j.BuildID, State: j.State, ScheduledAt: at}, nil
}

// EnvJob implements build.UploadStore.
func (s Uploads) EnvJob(ctx context.Context, envID string) (string, error) {
	e, err := buildGet[Environment](ctx, s.Table, EnvironmentKey(envID))
	if err != nil {
		return "", err
	}
	if e.JobID == "" {
		return "", fmt.Errorf("environment %s holds no job: %w", envID, build.ErrNotFound)
	}
	return e.JobID, nil
}

// CreateUpload implements build.UploadStore.
func (s Uploads) CreateUpload(ctx context.Context, u build.Upload) (build.Upload, error) {
	var z bytes.Buffer
	zw := gzip.NewWriter(&z)
	if _, err := zw.Write(u.Pipeline); err != nil {
		return build.Upload{}, err
	}
	if err := zw.Close(); err != nil {
		return build.Upload{}, err
	}
	if z.Len() > maxUploadItem {
		return build.Upload{}, fmt.Errorf("%w: the pipeline is %d bytes compressed; Thresh stores at most %d", build.ErrUploadTooLarge, z.Len(), maxUploadItem)
	}
	it, err := Encode(Upload{
		JobID: u.JobID, UUID: u.UUID, BuildID: u.BuildID, Digest: u.Digest, Replace: u.Replace, Pipeline: z.Bytes(),
		State: u.State, Message: u.Message, AcceptedAt: Time(u.AcceptedAt), Version: 1,
	})
	if err != nil {
		return build.Upload{}, err
	}
	err = s.Table.Create(ctx, it)
	if errors.Is(err, store.ErrExists) {
		return s.Upload(ctx, u.JobID, u.UUID)
	}
	if err != nil {
		return build.Upload{}, err
	}
	return u, nil
}

// Upload implements build.UploadStore.
func (s Uploads) Upload(ctx context.Context, jobID, uuid string) (build.Upload, error) {
	u, err := buildGet[Upload](ctx, s.Table, UploadKey(jobID, uuid))
	if err != nil {
		return build.Upload{}, err
	}
	return u.domain()
}

func (u Upload) domain() (build.Upload, error) {
	zr, err := gzip.NewReader(bytes.NewReader(u.Pipeline))
	if err != nil {
		return build.Upload{}, fmt.Errorf("upload %s of job %s: %w", u.UUID, u.JobID, err)
	}
	raw, err := io.ReadAll(zr)
	if err != nil {
		return build.Upload{}, fmt.Errorf("upload %s of job %s: %w", u.UUID, u.JobID, err)
	}
	at, err := parseTime(u.AcceptedAt)
	if err != nil {
		return build.Upload{}, err
	}
	return build.Upload{
		JobID: u.JobID, UUID: u.UUID, BuildID: u.BuildID, Digest: u.Digest, Replace: u.Replace, Pipeline: raw,
		State: u.State, Message: u.Message, AcceptedAt: at, Staged: u.Staged,
	}, nil
}

// UploadTarget implements build.UploadStore.
func (s Uploads) UploadTarget(ctx context.Context, buildID string) (build.UploadTarget, error) {
	snap, err := Builds{Table: s.Table, Blobs: s.Blobs}.Snapshot(ctx, buildID)
	if err != nil {
		return build.UploadTarget{}, err
	}
	b, err := buildGet[Build](ctx, s.Table, BuildKey(buildID))
	if err != nil {
		return build.UploadTarget{}, err
	}
	pl, err := Config{Table: s.Table}.Pipeline(ctx, b.PipelineID)
	if err != nil {
		return build.UploadTarget{}, fmt.Errorf("build %s: pipeline %s: %w", buildID, b.PipelineID, err)
	}
	cluster, err := Targeting{Table: s.Table}.Cluster(ctx, pl.ClusterID)
	if err != nil {
		return build.UploadTarget{}, err
	}
	return build.UploadTarget{
		Snapshot: snap, Number: b.Number, Branch: b.Branch, Commit: b.Commit, Message: b.Message, Env: b.Env,
		Pipeline: pl, Cluster: cluster,
	}, nil
}

// ApplyUpload implements build.UploadStore. It records the number of jobs
// on the upload, then writes the steps' and jobs' items in transactions of
// at most store.MaxTxActions: each is created, or overwrites the item an
// earlier apply of the upload wrote while that item's version is the one
// it was created with. The graph, with a record for each new node, and
// the upload's state then go in one transaction, conditioned on the
// graph's version and the upload being pending: until that lands, no
// evaluation reads the new jobs.
func (s Uploads) ApplyUpload(ctx context.Context, a build.AppliedUpload) error {
	gi, err := buildGet[BuildGraph](ctx, s.Table, BuildGraphKey(a.Upload.BuildID))
	if err != nil {
		return err
	}
	if gi.Version != a.GraphVersion {
		return fmt.Errorf("build %s graph at version %d: %w", a.Upload.BuildID, a.GraphVersion, build.ErrStale)
	}
	nodes := slices.Concat(gi.Nodes, make([]GraphNode, len(a.Graph.Nodes)-len(gi.Nodes)))
	// An uploaded job takes the uploading job's scheduled_at for its
	// place in its queue, and is created now, which its expiry counts
	// from.
	its, err := jobItems(a.Upload.BuildID, a.PipelineID, a.ScheduledAt, time.Now(), a.Steps, a.Jobs, nodes)
	if err != nil {
		return err
	}
	graph, err := json.Marshal(a.Graph)
	if err != nil {
		return err
	}
	records, err := json.Marshal(nodes)
	if err != nil {
		return err
	}
	if len(records) > MaxGraphRecords {
		return fmt.Errorf("%w: the build's graph would take %d bytes of node records; Thresh stores at most %d", build.ErrUploadTooLarge, len(records), MaxGraphRecords)
	}
	// With no bucket, a graph that would need one is refused before any
	// job is staged.
	if s.Blobs == nil && spills(graph, len(records)) {
		return fmt.Errorf("%w: %s: %w", build.ErrUploadTooLarge, noBlobs(graph, len(records)), ErrNoBlobs)
	}
	key := UploadKey(a.Upload.JobID, a.Upload.UUID)
	if a.Upload.Staged < len(a.Jobs) {
		_, err := s.Table.Update(ctx, key,
			expression.Set(expression.Name("staged"), expression.Value(len(a.Jobs))).Add(expression.Name("version"), expression.Value(1)),
			expression.Name("state").Equal(expression.Value(build.UploadPending)))
		if store.Refused(err) {
			return fmt.Errorf("upload %s of job %s: %w", a.Upload.UUID, a.Upload.JobID, build.ErrUploadSettled)
		}
		if err != nil {
			return err
		}
	}
	for _, it := range its {
		it[stagedBy] = &types.AttributeValueMemberS{Value: key.PK}
	}
	if err := s.writeStaged(ctx, key.PK, its); err != nil {
		return err
	}
	if s.beforeCommit != nil {
		if err := s.beforeCommit(ctx); err != nil {
			return err
		}
	}
	next := gi.Version + 1
	ng := BuildGraph{BuildID: gi.BuildID, Version: next, Nodes: nodes}
	if err := ng.setGraph(ctx, s.Blobs, graph, len(records)); err != nil {
		return err
	}
	graphItem, err := Encode(ng)
	if err != nil {
		return err
	}
	tx := new(store.Tx).
		Put(graphItem, expression.Name("version").Equal(expression.Value(a.GraphVersion))).
		Update(key, expression.Set(expression.Name("state"), expression.Value(build.UploadApplied)).
			Add(expression.Name("version"), expression.Value(1)),
			expression.Name("state").Equal(expression.Value(build.UploadPending))).
		ConditionCheck(BuildKey(a.Upload.BuildID), liveBuild())
	err = s.Table.Write(ctx, tx)
	if err == nil {
		if gi.GraphKey != ng.GraphKey {
			retireGraph(ctx, s.Blobs, gi.GraphKey)
		}
		return nil
	}
	retireLost(ctx, s.Table, s.Blobs, ng.BuildID, ng.Version, ng.GraphKey)
	var txErr *store.TxError
	if errors.As(err, &txErr) && txErr.Code == store.CodeConditionalCheckFailed {
		switch txErr.Index {
		case 0:
			return fmt.Errorf("build %s graph at version %d: %w", a.Upload.BuildID, a.GraphVersion, build.ErrStale)
		case 2:
			return fmt.Errorf("build %s is no longer live: %w", a.Upload.BuildID, build.ErrStale)
		}
		return fmt.Errorf("upload %s of job %s: %w", a.Upload.UUID, a.Upload.JobID, build.ErrUploadSettled)
	}
	return err
}

// liveBuild is the condition that a build is live (build.LiveStates).
func liveBuild() expression.ConditionBuilder {
	live := build.LiveStates()
	others := make([]expression.OperandBuilder, len(live)-1)
	for i, st := range live[1:] {
		others[i] = expression.Value(st)
	}
	return expression.Name("state").In(expression.Value(live[0]), others...)
}

// writeStaged writes its, the items of upload's apply, in transactions of
// store.MaxTxActions, and one at a time in a transaction that an item
// refused; an item refused alone is one an evaluation has moved on, which
// it keeps.
func (s Uploads) writeStaged(ctx context.Context, upload string, its []store.Item) error {
	for start := 0; start < len(its); start += store.MaxTxActions {
		chunk := its[start:min(start+store.MaxTxActions, len(its))]
		tx := new(store.Tx)
		for _, it := range chunk {
			tx.Put(it, overwritable(upload, it))
		}
		err := s.Table.Write(ctx, tx)
		if !store.Refused(err) {
			if err != nil {
				return err
			}
			continue
		}
		for _, it := range chunk {
			if err := s.Table.Write(ctx, new(store.Tx).Put(it, overwritable(upload, it))); err != nil && !store.Refused(err) {
				return err
			}
		}
	}
	return nil
}

// overwritable is the condition for putting it, an item of upload's
// apply: the item is absent, or upload's apply wrote it and, for a job,
// no evaluation has read it (unread).
func overwritable(upload string, it store.Item) expression.ConditionBuilder {
	mine := expression.Name(stagedBy).Equal(expression.Value(upload))
	if _, ok := it["state"]; ok {
		mine = unread(upload)
	}
	return expression.AttributeNotExists(expression.Name("pk")).Or(mine)
}

// unread is the condition that a job is one upload's apply wrote and no
// evaluation has read: it is in the state it was created in. Targeting
// may have placed it, which changes its queue and version, not its state.
func unread(upload string) expression.ConditionBuilder {
	initial, _ := state.Job.Create()
	return expression.Name(stagedBy).Equal(expression.Value(upload)).
		And(expression.Name("state").Equal(expression.Value(initial.State)))
}

// DiscardStaged implements build.UploadStore: each staged job, its step and
// its marker go in one transaction, conditioned on up being pending, up's
// apply having written them, and the job being unread. It stops when up
// is no longer pending, and fails on a job an evaluation has read, which
// a pending upload's can't be.
func (s Uploads) DiscardStaged(ctx context.Context, up build.Upload, staged []build.StagedJob) error {
	upload := UploadKey(up.JobID, up.UUID).PK
	mine := expression.AttributeNotExists(expression.Name("pk")).Or(expression.Name(stagedBy).Equal(expression.Value(upload)))
	pending := expression.Name("state").Equal(expression.Value(build.UploadPending))
	for _, sj := range staged {
		tx := new(store.Tx).
			ConditionCheck(UploadKey(up.JobID, up.UUID), pending).
			Delete(StepKey(up.BuildID, sj.StepID), mine)
		j, err := get[Job](ctx, s.Table, JobKey(sj.JobID))
		switch {
		case err == nil:
			tx.Delete(JobKey(sj.JobID), unread(upload))
			if j.WaitReason != "" {
				tx.Delete(UnplacedJobKey(j.ClusterID, sj.JobID), mine)
			}
		case !errors.Is(err, job.ErrNotFound):
			return err
		}
		err = s.Table.Write(ctx, tx)
		var txErr *store.TxError
		if errors.As(err, &txErr) && txErr.Code == store.CodeConditionalCheckFailed && txErr.Index == 0 {
			return nil
		}
		if err != nil {
			return fmt.Errorf("upload %s of job %s: discarding job %s: %w", up.UUID, up.JobID, sj.JobID, err)
		}
	}
	return nil
}

// SettleUpload implements build.UploadStore.
func (s Uploads) SettleUpload(ctx context.Context, jobID, uuid string, st build.UploadState, message string) error {
	upd := expression.Set(expression.Name("state"), expression.Value(st)).Add(expression.Name("version"), expression.Value(1))
	if message != "" {
		upd = upd.Set(expression.Name("message"), expression.Value(message))
	}
	_, err := s.Table.Update(ctx, UploadKey(jobID, uuid), upd, expression.Name("state").Equal(expression.Value(build.UploadPending)))
	if store.Refused(err) {
		return nil
	}
	return err
}

// view is what a stream record of an upload carries to the reactor: the
// upload without its pipeline.
func (u Upload) view() build.Upload {
	return build.Upload{JobID: u.JobID, UUID: u.UUID, BuildID: u.BuildID, State: u.State}
}
