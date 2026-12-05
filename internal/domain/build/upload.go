package build

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/ids"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/domain/targeting"
	"github.com/steading-ai/thresh/internal/pipeline"
	"github.com/steading-ai/thresh/internal/pipeline/cond"
	"github.com/steading-ai/thresh/internal/pipeline/dag"
)

var (
	// ErrNotYours reports an upload or a status request the credential
	// can't make for the job its path names: another job's token, an
	// agent token whose environment doesn't hold the job, a job that
	// doesn't exist, or one whose outcome is known (docs/security.md
	// "Job token").
	ErrNotYours = errors.New("build: the credential can't upload for that job")
	// ErrUploadReused reports an upload whose uuid the job already used
	// for another request body.
	ErrUploadReused = errors.New("build: the upload's uuid was used with another body")
	// ErrUploadInvalid reports an upload request that isn't one the agent
	// sends: a uuid that isn't one, or a pipeline that isn't an object.
	ErrUploadInvalid = errors.New("build: the upload request isn't one the agent sends")
	// ErrUploadTooLarge reports an upload too large to store, or one
	// whose steps would make the build's graph too large to store.
	ErrUploadTooLarge = errors.New("build: the upload is too large")
	// ErrUploadSettled reports an upload that is no longer pending when
	// it is applied.
	ErrUploadSettled = errors.New("build: the upload is no longer pending")
)

// MaxUploadMessage bounds a rejected upload's message, in bytes: a
// pipeline with many problems lists them all until then.
const MaxUploadMessage = 4 << 10

// MaxUploadBytes bounds an upload's pipeline, as compact JSON. The store
// keeps it compressed in one item, so it may refuse a smaller one with
// ErrUploadTooLarge.
const MaxUploadBytes = 4 << 20

// UploadState is where an upload stands, as pipeline.upload_status
// answers it (docs/specs/010-pipeline-uploads.md "Server-side status
// values"). Thresh doesn't report processing: an upload is pending until
// its one write applies it.
type UploadState string

// The upload states.
const (
	UploadPending UploadState = "pending"
	UploadApplied UploadState = "applied"
	// UploadRejected is a pipeline Thresh refused, with nothing applied.
	UploadRejected UploadState = "rejected"
	// UploadFailed is an upload Thresh couldn't apply for a reason of its
	// own, with nothing applied.
	UploadFailed UploadState = "failed"
)

// Upload is one pipeline change, keyed by the job that uploaded it and
// the agent's uuid.
type Upload struct {
	JobID   string
	UUID    string
	BuildID string
	// Digest identifies the request body, so a retry is told from another
	// request under the same uuid.
	Digest  string
	Replace bool
	// Pipeline is the uploaded pipeline, as compact JSON.
	Pipeline   []byte
	State      UploadState
	Message    string
	AcceptedAt time.Time
	// Staged counts the jobs an apply wrote before the upload settled
	// (Staged), which a rejection removes.
	Staged int
}

// StagedJob names a job an apply of an upload writes, and its step.
type StagedJob struct {
	StepID, JobID string
}

// Staged returns the first n jobs an apply of up writes. A job is named
// by its place in the upload, so every apply of up, whatever the build
// has gained in between, names the same items.
func Staged(up Upload, n int) []StagedJob {
	seed := up.JobID + "/" + up.UUID + "/"
	out := make([]StagedJob, n)
	for i := range out {
		k := fmt.Sprint(i + 1)
		out[i] = StagedJob{StepID: ids.Derived(up.AcceptedAt, seed+"step/"+k), JobID: ids.Derived(up.AcceptedAt, seed+"job/"+k)}
	}
	return out
}

// UploadRequest is the body of pipeline.upload.
type UploadRequest struct {
	UUID     string
	Pipeline json.RawMessage
	Replace  bool
}

// Uploader is the credential a request came with: a job token names its
// job, an agent access token its environment.
type Uploader struct {
	JobID string
	EnvID string
}

// UploadingJob is what an upload reads of the job it is made from.
type UploadingJob struct {
	ID      string
	BuildID string
	State   state.JobState
	// ScheduledAt is when the job was scheduled, which the jobs its upload
	// creates are scheduled at, as Buildkite schedules them.
	ScheduledAt time.Time
}

// UploadTarget is what applying an upload reads of its build.
type UploadTarget struct {
	Snapshot
	Number  uint64
	Branch  string
	Commit  string
	Message string
	Env     map[string]string
	// Pipeline is the build's pipeline, and Cluster its cluster's queues.
	Pipeline config.Pipeline
	Cluster  targeting.Cluster
}

// AppliedUpload is what applying an upload writes: its steps and jobs,
// then the graph and the upload's state together, conditioned on the
// graph's version and the upload being pending.
type AppliedUpload struct {
	Upload       Upload
	PipelineID   string
	Graph        *dag.Graph
	GraphVersion state.Version
	Steps        []NewStep
	Jobs         []NewJob
	// ScheduledAt is the uploading job's.
	ScheduledAt time.Time
}

// UploadStore keeps uploads: items.Uploads.
type UploadStore interface {
	// UploadingJob returns the job, or an error wrapping ErrNotFound.
	UploadingJob(ctx context.Context, jobID string) (UploadingJob, error)
	// EnvJob returns the job environment envID holds, or an error
	// wrapping ErrNotFound.
	EnvJob(ctx context.Context, envID string) (string, error)
	// CreateUpload stores u unless the job already has an upload under
	// u's uuid, and returns the upload stored under it. It fails with
	// ErrUploadTooLarge for one it can't store.
	CreateUpload(ctx context.Context, u Upload) (Upload, error)
	// Upload returns the job's upload under uuid, or an error wrapping
	// ErrNotFound.
	Upload(ctx context.Context, jobID, uuid string) (Upload, error)
	// UploadTarget reads the build, strongly consistent.
	UploadTarget(ctx context.Context, buildID string) (UploadTarget, error)
	// ApplyUpload writes a. It records on the upload how many jobs it
	// writes (Upload.Staged) before writing them, and may overwrite the
	// items an earlier apply of the upload wrote that no evaluation has
	// read. It fails with ErrStale when the graph's version has moved,
	// ErrUploadSettled when the upload is no longer pending, and
	// ErrUploadTooLarge when the graph would be too large to store,
	// writing nothing in that case.
	ApplyUpload(ctx context.Context, a AppliedUpload) error
	// DiscardStaged removes the items of staged, jobs that applies of up
	// wrote and no evaluation has read, and leaves any other item alone.
	DiscardStaged(ctx context.Context, up Upload, staged []StagedJob) error
	// SettleUpload moves a pending upload to s with message; an upload
	// already settled is left as it is.
	SettleUpload(ctx context.Context, jobID, uuid string, s UploadState, message string) error
}

// Uploads is the pipeline upload use cases (docs/specs/010-pipeline-uploads.md).
type Uploads struct {
	Store UploadStore
	// Attempts bounds the re-reads of an apply that loses a race; 10 when
	// zero.
	Attempts int
	Now      func() time.Time
}

// uuidPattern is a UUID, which the agent sends in lower case.
var uuidPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

// Accept stores an upload from jobID as pending, for Apply to apply. A
// repeated request, with the uuid and body of one already accepted,
// returns that upload, whatever its state; the uuid with another body is
// ErrUploadReused.
func (u *Uploads) Accept(ctx context.Context, c Uploader, jobID string, r UploadRequest) (Upload, error) {
	j, err := u.authorize(ctx, c, jobID)
	if err != nil {
		return Upload{}, err
	}
	if state.Job.Terminal(j.State) {
		return Upload{}, fmt.Errorf("%w: job %s has ended", ErrNotYours, jobID)
	}
	if !uuidPattern.MatchString(r.UUID) {
		return Upload{}, fmt.Errorf("%w: uuid %q isn't a lower-case UUID", ErrUploadInvalid, r.UUID)
	}
	var compact bytes.Buffer
	if err := json.Compact(&compact, r.Pipeline); err != nil || !bytes.HasPrefix(compact.Bytes(), []byte("{")) {
		return Upload{}, fmt.Errorf("%w: pipeline isn't a JSON object", ErrUploadInvalid)
	}
	if compact.Len() > MaxUploadBytes {
		return Upload{}, fmt.Errorf("%w: the pipeline is %d bytes of JSON; Thresh takes at most %d", ErrUploadTooLarge, compact.Len(), MaxUploadBytes)
	}
	sum := sha256.New()
	_, _ = fmt.Fprintf(sum, "%s\x00%t\x00", r.UUID, r.Replace)
	sum.Write(compact.Bytes())
	up := Upload{
		JobID: jobID, UUID: r.UUID, BuildID: j.BuildID, Digest: hex.EncodeToString(sum.Sum(nil)), Replace: r.Replace,
		Pipeline: compact.Bytes(), State: UploadPending, AcceptedAt: u.now(),
	}
	stored, err := u.Store.CreateUpload(ctx, up)
	if err != nil {
		return Upload{}, err
	}
	if stored.Digest != up.Digest {
		return Upload{}, fmt.Errorf("%w: uuid %s", ErrUploadReused, r.UUID)
	}
	return stored, nil
}

// Status returns jobID's upload under uuid. An upload the credential
// can't reach is ErrNotFound, as one that doesn't exist is, so the answer
// reveals nothing of another job's uploads.
func (u *Uploads) Status(ctx context.Context, c Uploader, jobID, uuid string) (Upload, error) {
	if _, err := u.authorize(ctx, c, jobID); err != nil {
		if errors.Is(err, ErrNotYours) {
			return Upload{}, fmt.Errorf("%w: %w", ErrNotFound, err)
		}
		return Upload{}, err
	}
	return u.Store.Upload(ctx, jobID, uuid)
}

// authorize returns the job when c may upload for it.
func (u *Uploads) authorize(ctx context.Context, c Uploader, jobID string) (UploadingJob, error) {
	own := c.JobID
	if own == "" {
		id, err := u.Store.EnvJob(ctx, c.EnvID)
		if errors.Is(err, ErrNotFound) {
			return UploadingJob{}, fmt.Errorf("%w: environment %s holds no job", ErrNotYours, c.EnvID)
		}
		if err != nil {
			return UploadingJob{}, err
		}
		own = id
	}
	if own != jobID {
		return UploadingJob{}, fmt.Errorf("%w: job %s", ErrNotYours, jobID)
	}
	j, err := u.Store.UploadingJob(ctx, jobID)
	if errors.Is(err, ErrNotFound) {
		return UploadingJob{}, fmt.Errorf("%w: job %s: %w", ErrNotYours, jobID, err)
	}
	return j, err
}

// Apply applies jobID's pending upload under uuid, or rejects it: it
// validates the pipeline against the build, evaluates each step's if and
// branches, expands matrix and parallel steps, and inserts the steps
// after the uploading job's step (dag.Insert). An upload that isn't
// pending is left as it is, so Apply may be repeated.
//
// The steps' and jobs' items are written before the graph names them, so
// a failure between the writes leaves only items no evaluation reads;
// their IDs derive from the upload, so the next attempt names the same
// ones.
func (u *Uploads) Apply(ctx context.Context, jobID, uuid string) error {
	attempts := cmp.Or(u.Attempts, 10)
	for range attempts {
		up, err := u.Store.Upload(ctx, jobID, uuid)
		if err != nil {
			return err
		}
		if up.State != UploadPending {
			return nil
		}
		j, err := u.Store.UploadingJob(ctx, jobID)
		if err != nil {
			return err
		}
		t, err := u.Store.UploadTarget(ctx, up.BuildID)
		if err != nil {
			return err
		}
		a, problem := plan(up, j, t)
		if problem != nil {
			return u.reject(ctx, up, clip(problem.Error()))
		}
		err = u.Store.ApplyUpload(ctx, a)
		switch {
		case errors.Is(err, ErrStale):
			continue
		case errors.Is(err, ErrUploadSettled):
			return nil
		case errors.Is(err, ErrUploadTooLarge):
			return u.reject(ctx, up, err.Error())
		}
		return err
	}
	// The build moved under every attempt: the upload fails, as one
	// Thresh couldn't apply rather than one it refused.
	up, err := u.Store.Upload(ctx, jobID, uuid)
	if err != nil {
		return err
	}
	if up.State != UploadPending {
		return nil
	}
	return u.settle(ctx, up, UploadFailed, fmt.Sprintf("Thresh couldn't apply the upload: the build changed under each of %d attempts", attempts))
}

// reject rejects up with message (settle).
func (u *Uploads) reject(ctx context.Context, up Upload, message string) error {
	return u.settle(ctx, up, UploadRejected, message)
}

// settle removes what earlier applies of up wrote, then moves it to st
// with message. A failure in between leaves up pending, so a redelivery
// removes and settles again.
func (u *Uploads) settle(ctx context.Context, up Upload, st UploadState, message string) error {
	if up.Staged > 0 {
		if err := u.Store.DiscardStaged(ctx, up, Staged(up, up.Staged)); err != nil {
			return err
		}
	}
	return u.Store.SettleUpload(ctx, up.JobID, up.UUID, st, message)
}

// plan decides what applying up to t writes, or why it is rejected.
func plan(up Upload, j UploadingJob, t UploadTarget) (AppliedUpload, error) {
	if !live(t.State) {
		return AppliedUpload{}, fmt.Errorf("the build is %s, so it takes no more steps", t.State)
	}
	anchor := dag.None
	for id, jobs := range t.Jobs {
		if slices.ContainsFunc(jobs, func(bj Job) bool { return bj.ID == up.JobID }) {
			anchor = id
		}
	}
	if anchor == dag.None || t.Graph.Nodes[anchor].Removed {
		return AppliedUpload{}, fmt.Errorf("job %s is no longer one of the build's steps' latest jobs", up.JobID)
	}
	p, err := pipeline.Parse(bytes.NewReader(up.Pipeline))
	if err != nil {
		return AppliedUpload{}, err
	}
	if err := uploadable(p.Steps, "steps"); err != nil {
		return AppliedUpload{}, err
	}
	removed := map[dag.ID]bool{}
	if up.Replace {
		removed = replaced(t, anchor)
	}
	existing := pipeline.Build{Keys: map[string]bool{}}
	for _, n := range t.Graph.Nodes {
		if removed[n.ID] || n.Removed {
			continue
		}
		if n.Key != "" {
			existing.Keys[n.Key] = true
		}
		existing.Jobs += len(t.Jobs[n.ID])
	}
	if err := pipeline.Validate(p, existing); err != nil {
		return AppliedUpload{}, err
	}
	pipeline.InheritSecrets(p)
	inheritEnv(p, t.Env)
	include, conditions := t.include()
	var remove func(dag.ID) bool
	if up.Replace {
		remove = func(id dag.ID) bool { return removed[id] }
	}
	g, nodes, err := pipeline.Insert(t.Graph, anchor, p, include, remove)
	if err := cmp.Or(conditions(), err); err != nil {
		return AppliedUpload{}, err
	}
	pipelineAgents, err := p.Agents()
	if err != nil {
		return AppliedUpload{}, err
	}
	a := AppliedUpload{
		Upload: up, PipelineID: t.Pipeline.ID, Graph: g, GraphVersion: t.GraphVersion, ScheduledAt: j.ScheduledAt,
	}
	order := uint64(0)
	for _, jobs := range t.Jobs {
		for _, bj := range jobs {
			order = max(order, bj.UploadOrder)
		}
	}
	initial, _ := state.Job.Create()
	var specs []*pipeline.Step
	var at []dag.ID
	for _, n := range nodes {
		if !dag.Kind(n.Step.Kind).HasJobs() {
			continue
		}
		expanded, err := pipeline.Expand(n.Step)
		if err != nil {
			return AppliedUpload{}, fmt.Errorf("%s: %w", g.Nodes[n.ID].Path, err)
		}
		for _, spec := range expanded {
			specs = append(specs, spec.Step)
			at = append(at, n.ID)
		}
	}
	for i, named := range Staged(up, len(specs)) {
		order++
		a.Steps = append(a.Steps, NewStep{ID: named.StepID, Step: specs[i]})
		a.Jobs = append(a.Jobs, NewJob{
			ID: named.JobID, StepID: named.StepID, Node: at[i], State: initial,
			ClusterID: t.Pipeline.ClusterID, Placement: targeting.Place(t.Cluster, specs[i].Agents, pipelineAgents),
			Priority: cmp.Or(specs[i].Priority, t.Pipeline.Priority), UploadOrder: order,
		})
	}
	return a, nil
}

// uploadable refuses a step Thresh can't run: a trigger step.
func uploadable(steps []*pipeline.Step, path string) error {
	for i, st := range steps {
		p := fmt.Sprintf("%s[%d]", path, i)
		if st.Kind == pipeline.KindTrigger {
			return &Unsupported{Path: p, Reason: "a trigger step, which Thresh doesn't run"}
		}
		if st.Group != nil {
			if err := uploadable(st.Group.Steps, p+".steps"); err != nil {
				return err
			}
		}
	}
	return nil
}

// replaced returns the steps an upload with replace from the step at
// anchor removes: each top-level step after anchor's that hasn't started,
// with a group's steps. A wait step hasn't, nor has a step whose jobs are
// all pending, waiting or blocked, nor a group whose steps all haven't.
func replaced(t UploadTarget, anchor dag.ID) map[dag.ID]bool {
	top := anchor
	for t.Graph.Nodes[top].Group != dag.None {
		top = t.Graph.Nodes[top].Group
	}
	order := t.Graph.TopLevel()
	out := map[dag.ID]bool{}
	var unstarted func(id dag.ID) bool
	unstarted = func(id dag.ID) bool {
		n := t.Graph.Nodes[id]
		for _, m := range n.Members {
			if !unstarted(m) {
				return false
			}
		}
		for _, j := range t.Jobs[id] {
			if j.State != state.JobPending && j.State != state.JobWaiting && j.State != state.JobBlocked {
				return false
			}
		}
		return true
	}
	var mark func(id dag.ID)
	mark = func(id dag.ID) {
		out[id] = true
		for _, m := range t.Graph.Nodes[id].Members {
			mark(m)
		}
	}
	for _, id := range order[slices.Index(order, top)+1:] {
		if !t.Graph.Nodes[id].Removed && unstarted(id) {
			mark(id)
		}
	}
	return out
}

// include returns the build's include function, which decides each
// uploaded step's if and branches against the build
// (docs/conditionals.md), and a function returning the problems it met.
func (t UploadTarget) include() (func(*pipeline.Step) bool, func() error) {
	ctx := cond.MapContext{
		Vars: map[string]any{
			"build.branch": t.Branch, "build.commit": t.Commit, "build.message": t.Message,
			"build.number": int64(t.Number), "build.id": t.BuildID,
			"pipeline.slug": t.Pipeline.Slug, "pipeline.id": t.Pipeline.ID,
			"pipeline.default_branch": t.Pipeline.DefaultBranch, "pipeline.repository": t.Pipeline.Repository,
		},
		Envs: t.Env,
	}
	var problems []string
	include := func(st *pipeline.Step) bool {
		if len(st.Branches) > 0 && !cond.MatchBranches(st.Branches, t.Branch) {
			return false
		}
		if strings.TrimSpace(st.If) == "" {
			return true
		}
		e, err := cond.Parse(st.If, cond.Options{Scope: cond.StepScope})
		if err != nil {
			problems = append(problems, fmt.Sprintf("if %q: %v", st.If, err))
			return false
		}
		ok, err := e.Eval(ctx)
		if err != nil {
			problems = append(problems, fmt.Sprintf("if %q: %v", st.If, err))
			return false
		}
		return ok
	}
	return include, func() error {
		if len(problems) == 0 {
			return nil
		}
		return errors.New(strings.Join(problems, "; "))
	}
}

func (u *Uploads) now() time.Time {
	if u.Now == nil {
		return time.Now()
	}
	return u.Now()
}

// clip cuts message to MaxUploadMessage bytes, at a rune boundary, marking
// the cut.
func clip(message string) string {
	const more = " …"
	if len(message) <= MaxUploadMessage {
		return message
	}
	cut := MaxUploadMessage - len(more)
	for cut > 0 && !utf8.RuneStart(message[cut]) {
		cut--
	}
	return message[:cut] + more
}
