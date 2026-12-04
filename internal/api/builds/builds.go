// Package builds serves the native API's BuildService and JobService
// (proto/thresh/v1/build_service.proto) over the use cases the agent edge
// and the development route call too (R30): submission, cancellation,
// retry and unblock in internal/domain/build and cancel, and the reads of
// internal/domain/observe, each only where the call's token reaches
// (docs/adr/0006-ingress-and-native-api.md "Scopes", R31).
package builds

import (
	"context"
	"encoding/base64"
	"errors"
	"strings"

	surfacev1 "github.com/steading-ai/workshop/gen/steading/surface/v1"
	"github.com/steading-ai/workshop/idempotency"
	"github.com/steading-ai/workshop/rpcerror"
	"google.golang.org/protobuf/proto"

	threshv1 "github.com/steading-ai/thresh/gen/thresh/v1"
	"github.com/steading-ai/thresh/gen/thresh/v1/threshv1connect"
	"github.com/steading-ai/thresh/internal/api/resource"
	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/observe"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/pipeline"
)

// Page sizes of ListBuilds and ListJobs. MaxPageSize is the
// max_page_size the proto declares; a larger page_size is clamped to it.
const (
	DefaultPageSize = 50
	MaxPageSize     = 100
)

// Submitter creates builds: *build.Submitter.
type Submitter interface {
	Submit(ctx context.Context, s build.Submission) (build.Submitted, error)
}

// Canceler cancels builds: *cancel.Service.
type Canceler interface {
	CancelBuild(ctx context.Context, buildID string, by build.Cancel, rcpt build.Receipt[state.BuildState]) error
}

// Retrier retries jobs: *build.Retrier.
type Retrier interface {
	Retry(ctx context.Context, jobID, reason, actor string, rcpt build.Receipt[string]) (string, error)
}

// Unblocker unblocks block and input steps' jobs: *build.Unblocker.
type Unblocker interface {
	Unblock(ctx context.Context, jobID string, values map[string]string, rcpt build.Receipt[string]) error
}

// Handlers implements BuildService and JobService.
type Handlers struct {
	Observe   *observe.Service
	Lister    observe.Lister
	Submitter Submitter
	Canceler  Canceler
	Retrier   Retrier
	Unblocker Unblocker
	// Viewer is who the call's token lets see what.
	Viewer func(ctx context.Context) observe.Viewer
	// Actor names who made the call, as cancellations and retries record
	// it.
	Actor func(ctx context.Context) string
}

var (
	_ threshv1connect.BuildServiceHandler = (*Handlers)(nil)
	_ threshv1connect.JobServiceHandler   = (*Handlers)(nil)
)

// GetBuild implements BuildService.
func (h *Handlers) GetBuild(ctx context.Context, req *threshv1.GetBuildRequest) (*threshv1.GetBuildResponse, error) {
	b, err := h.build(ctx, req.GetBuildId())
	if err != nil {
		return nil, err
	}
	return &threshv1.GetBuildResponse{Build: b}, nil
}

func (h *Handlers) build(ctx context.Context, id string) (*threshv1.Build, error) {
	b, p, err := h.Observe.Build(ctx, h.Viewer(ctx), id)
	if err != nil {
		return nil, fail(err, "build_id")
	}
	return resource.Build(b, p.Slug), nil
}

func (h *Handlers) job(ctx context.Context, id string) (*threshv1.Job, error) {
	j, _, err := h.Observe.Job(ctx, h.Viewer(ctx), id)
	if err != nil {
		return nil, fail(err, "job_id")
	}
	return resource.Job(j), nil
}

// ListBuilds implements BuildService.
func (h *Handlers) ListBuilds(ctx context.Context, req *threshv1.ListBuildsRequest) (*threshv1.ListBuildsResponse, error) {
	size, cursor, err := paging(req.GetPageSize(), req.GetPageToken())
	if err != nil {
		return nil, err
	}
	f := observe.BuildFilter{Branch: req.GetBranch(), State: resource.BuildStateOf(req.GetState())}
	if t := req.GetCreatedAfter(); t != nil {
		f.CreatedAfter = t.AsTime()
	}
	if t := req.GetCreatedBefore(); t != nil {
		f.CreatedBefore = t.AsTime()
	}
	page, err := h.Observe.ListBuilds(ctx, h.Lister, h.Viewer(ctx), req.GetPipelineSlug(), f, cursor, size)
	if err != nil {
		return nil, failPipeline(err)
	}
	out := &threshv1.ListBuildsResponse{NextPageToken: token(page.Next)}
	for _, b := range page.Builds {
		out.Builds = append(out.Builds, resource.Build(b, page.Pipeline.Slug))
	}
	return out, nil
}

// GetBuildGraph implements BuildService.
func (h *Handlers) GetBuildGraph(ctx context.Context, req *threshv1.GetBuildGraphRequest) (*threshv1.GetBuildGraphResponse, error) {
	g, err := h.Observe.Graph(ctx, h.Lister, h.Viewer(ctx), req.GetBuildId())
	if err != nil {
		return nil, fail(err, "build_id")
	}
	out := &threshv1.GetBuildGraphResponse{}
	for _, j := range g.Jobs {
		out.Jobs = append(out.Jobs, resource.Job(j))
	}
	for _, e := range g.Edges {
		out.Edges = append(out.Edges, &threshv1.JobEdge{FromJobId: e.To, ToJobId: e.From})
	}
	return out, nil
}

// SubmitBuild implements BuildService. A token restricted to pipelines
// can't tell a pipeline outside them from one that doesn't exist. The
// response is the build as its creation wrote it, which the call's
// receipt holds too.
func (h *Handlers) SubmitBuild(ctx context.Context, req *threshv1.SubmitBuildRequest) (*threshv1.SubmitBuildResponse, error) {
	slug := req.GetPipelineSlug()
	if slug == "" {
		return nil, invalid("pipeline_slug", "pipeline_slug is required")
	}
	if !h.Viewer(ctx).Sees(slug) {
		return nil, pipelineNotFound(slug, nil)
	}
	var resp *threshv1.SubmitBuildResponse
	_, err := h.Submitter.Submit(ctx, build.Submission{
		PipelineSlug: slug, Commit: req.GetCommit(), Branch: req.GetBranch(), Message: req.GetMessage(),
		YAML: req.GetPipelineYaml(), Env: req.GetEnv(), MetaData: req.GetMetaData(),
		Receipt: func(c build.Created) (idempotency.Write, error) {
			b := c.Build
			resp = &threshv1.SubmitBuildResponse{Build: resource.Build(observe.Build{
				ID: b.ID, PipelineID: b.PipelineID, Number: c.Number, State: b.State.State,
				Commit: b.Commit, Branch: b.Branch, Message: b.Message, CreatedAt: b.CreatedAt, Env: b.Env,
			}, slug)}
			return receipt(ctx, resp)
		},
	})
	var (
		perr  *pipeline.Error
		perrs pipeline.Errors
		unsup *build.Unsupported
	)
	switch {
	case errors.Is(err, config.ErrNotFound):
		return nil, pipelineNotFound(slug, err)
	case errors.As(err, &unsup):
		return nil, rpcerror.New(threshv1.BuildErrorReason_BUILD_ERROR_REASON_PIPELINE_UNSUPPORTED, "submission doesn't take this pipeline: "+unsup.Error(),
			rpcerror.WithMetadata("path", unsup.Path), rpcerror.WithCause(err))
	case errors.As(err, &perr):
		return nil, pipelineInvalid([]*pipeline.Error{perr}, err)
	case errors.As(err, &perrs):
		return nil, pipelineInvalid(perrs, err)
	case err != nil:
		return nil, rpcerror.From(err)
	}
	return resp, nil
}

// CancelBuild implements BuildService. Canceling a build that has ended
// changes nothing and answers it as it is; otherwise the response is the
// build in the state cancellation moved it to.
func (h *Handlers) CancelBuild(ctx context.Context, req *threshv1.CancelBuildRequest) (*threshv1.CancelBuildResponse, error) {
	b, err := h.build(ctx, req.GetBuildId())
	if err != nil {
		return nil, err
	}
	var resp *threshv1.CancelBuildResponse
	err = h.Canceler.CancelBuild(ctx, req.GetBuildId(), build.Cancel{Actor: h.Actor(ctx)}, func(s state.BuildState) (idempotency.Write, error) {
		after := proto.CloneOf(b)
		after.State = resource.BuildState(s)
		resp = &threshv1.CancelBuildResponse{Build: after}
		return receipt(ctx, resp)
	})
	if err != nil {
		return nil, fail(err, "build_id")
	}
	return resp, nil
}

// RetryJob implements BuildService. The response is the new attempt as
// the retry creates it: pending, until its build's evaluation releases
// it.
func (h *Handlers) RetryJob(ctx context.Context, req *threshv1.RetryJobRequest) (*threshv1.RetryJobResponse, error) {
	j, _, err := h.Observe.Job(ctx, h.Viewer(ctx), req.GetJobId())
	if err != nil {
		return nil, fail(err, "job_id")
	}
	var resp *threshv1.RetryJobResponse
	_, err = h.Retrier.Retry(ctx, req.GetJobId(), "", h.Actor(ctx), func(id string) (idempotency.Write, error) {
		next := observe.Job{
			ID: id, BuildID: j.BuildID, PipelineID: j.PipelineID, StepKey: j.StepKey, Label: j.Label, Type: j.Type,
			State: state.JobPending, Attempt: j.Attempt + 1, RetryOf: j.ID, QueueID: j.QueueID, ConcurrencyGroup: j.ConcurrencyGroup,
		}
		resp = &threshv1.RetryJobResponse{Job: resource.Job(observe.WithReason(next))}
		return receipt(ctx, resp)
	})
	if err != nil {
		return nil, fail(err, "job_id")
	}
	return resp, nil
}

// UnblockJob implements BuildService. The response is the job, unblocked.
func (h *Handlers) UnblockJob(ctx context.Context, req *threshv1.UnblockJobRequest) (*threshv1.UnblockJobResponse, error) {
	j, _, err := h.Observe.Job(ctx, h.Viewer(ctx), req.GetJobId())
	if err != nil {
		return nil, fail(err, "job_id")
	}
	var resp *threshv1.UnblockJobResponse
	err = h.Unblocker.Unblock(ctx, req.GetJobId(), req.GetFields(), func(string) (idempotency.Write, error) {
		j.State, j.WaitReason = state.JobUnblocked, ""
		resp = &threshv1.UnblockJobResponse{Job: resource.Job(j)}
		return receipt(ctx, resp)
	})
	if err != nil {
		return nil, fail(err, "job_id")
	}
	return resp, nil
}

// receipt returns the receipt to commit with the call's work, or nil when
// the call needs none.
func receipt(ctx context.Context, response proto.Message) (idempotency.Write, error) {
	w, ok, err := idempotency.ReceiptFor(ctx, response)
	if !ok {
		return nil, err
	}
	return w, err
}

// GetJob implements JobService.
func (h *Handlers) GetJob(ctx context.Context, req *threshv1.GetJobRequest) (*threshv1.GetJobResponse, error) {
	j, err := h.job(ctx, req.GetJobId())
	if err != nil {
		return nil, err
	}
	return &threshv1.GetJobResponse{Job: j}, nil
}

// ListJobs implements JobService.
func (h *Handlers) ListJobs(ctx context.Context, req *threshv1.ListJobsRequest) (*threshv1.ListJobsResponse, error) {
	size, cursor, err := paging(req.GetPageSize(), req.GetPageToken())
	if err != nil {
		return nil, err
	}
	f := observe.JobFilter{QueueID: req.GetQueueId(), State: resource.JobStateOf(req.GetState())}
	page, err := h.Observe.ListJobs(ctx, h.Lister, h.Viewer(ctx), req.GetBuildId(), f, cursor, size)
	if err != nil {
		return nil, fail(err, "build_id")
	}
	out := &threshv1.ListJobsResponse{NextPageToken: token(page.Next)}
	for _, j := range page.Jobs {
		out.Jobs = append(out.Jobs, resource.Job(j))
	}
	return out, nil
}

// paging reads a List request's page_size, clamped to MaxPageSize, and
// its page_token.
func paging(size int32, pageToken string) (int, string, error) {
	switch {
	case size < 0:
		return 0, "", invalid("page_size", "page_size is negative")
	case size == 0:
		size = DefaultPageSize
	case size > MaxPageSize:
		size = MaxPageSize
	}
	if pageToken == "" {
		return int(size), "", nil
	}
	c, err := base64.RawURLEncoding.DecodeString(pageToken)
	if err != nil || len(c) == 0 {
		return 0, "", invalid("page_token", "page_token is not one this procedure returned")
	}
	return int(size), string(c), nil
}

func token(cursor string) string {
	if cursor == "" {
		return ""
	}
	return base64.RawURLEncoding.EncodeToString([]byte(cursor))
}

func invalid(field, msg string) error {
	return rpcerror.New(surfacev1.CommonReason_COMMON_REASON_INVALID_ARGUMENT, msg, rpcerror.WithMetadata("field", field))
}

func pipelineNotFound(slug string, cause error) error {
	opts := []rpcerror.Option{rpcerror.WithMetadata("pipeline_slug", slug)}
	if cause != nil {
		opts = append(opts, rpcerror.WithCause(cause))
	}
	return rpcerror.New(threshv1.BuildErrorReason_BUILD_ERROR_REASON_PIPELINE_NOT_FOUND, "no such pipeline that this token can read", opts...)
}

func pipelineInvalid(errs []*pipeline.Error, cause error) error {
	msgs := make([]string, len(errs))
	for i, e := range errs {
		msgs[i] = e.Error()
	}
	opts := []rpcerror.Option{rpcerror.WithCause(cause)}
	if len(errs) > 0 && errs[0].Path != "" {
		opts = append(opts, rpcerror.WithMetadata("path", errs[0].Path))
	}
	return rpcerror.New(threshv1.BuildErrorReason_BUILD_ERROR_REASON_PIPELINE_INVALID, "the pipeline isn't valid: "+strings.Join(msgs, "; "), opts...)
}

// failPipeline answers a list of a pipeline's builds: a pipeline missing
// or out of the token's reach is PIPELINE_NOT_FOUND.
func failPipeline(err error) error {
	if errors.Is(err, observe.ErrNotFound) {
		return rpcerror.New(threshv1.BuildErrorReason_BUILD_ERROR_REASON_PIPELINE_NOT_FOUND, "no such pipeline that this token can read",
			rpcerror.WithMetadata("field", "pipeline_slug"), rpcerror.WithCause(err))
	}
	return fail(err, "pipeline_slug")
}

// fail answers a use case's error. Something missing and something the
// token may not see are answered alike (docs/security.md "Isolation").
func fail(err error, field string) error {
	var ferrs build.FieldErrors
	switch {
	case errors.Is(err, observe.ErrNotFound), errors.Is(err, build.ErrNotFound):
		return rpcerror.New(surfacev1.CommonReason_COMMON_REASON_NOT_FOUND, "no such "+strings.TrimSuffix(field, "_id")+" that this token can read",
			rpcerror.WithMetadata("field", field), rpcerror.WithCause(err))
	case errors.Is(err, observe.ErrBadCursor):
		return invalid("page_token", "page_token is not one this procedure returned")
	case errors.Is(err, observe.ErrInvalid):
		msg := strings.TrimPrefix(err.Error(), observe.ErrInvalid.Error()+": ")
		return rpcerror.New(surfacev1.CommonReason_COMMON_REASON_INVALID_ARGUMENT, msg, rpcerror.WithCause(err))
	case errors.Is(err, build.ErrBuildEnded):
		return rpcerror.New(threshv1.BuildErrorReason_BUILD_ERROR_REASON_BUILD_ENDED, build.ErrBuildEnded.Error(), rpcerror.WithCause(err))
	case errors.Is(err, build.ErrNotRetriable), errors.Is(err, build.ErrSuperseded):
		return rpcerror.New(threshv1.BuildErrorReason_BUILD_ERROR_REASON_JOB_NOT_RETRIABLE, err.Error(), rpcerror.WithCause(err))
	case errors.Is(err, build.ErrNotBlocked):
		return rpcerror.New(threshv1.BuildErrorReason_BUILD_ERROR_REASON_JOB_NOT_BLOCKED, build.ErrNotBlocked.Error(), rpcerror.WithCause(err))
	case errors.As(err, &ferrs):
		opts := []rpcerror.Option{rpcerror.WithCause(err)}
		for _, f := range ferrs {
			opts = append(opts, rpcerror.WithMetadata("fields."+f.Key, f.Message))
		}
		return rpcerror.New(threshv1.BuildErrorReason_BUILD_ERROR_REASON_FIELDS_INVALID, "the fields don't answer the step's: "+ferrs.Error(), opts...)
	}
	return rpcerror.From(err)
}
