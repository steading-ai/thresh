package operator

import (
	"context"
	"errors"
	"maps"
	"time"

	"connectrpc.com/connect"

	surfacev1 "github.com/steading-ai/workshop/gen/steading/surface/v1"
	"github.com/steading-ai/workshop/idempotency"
	"github.com/steading-ai/workshop/rpcerror"
	"google.golang.org/protobuf/proto"

	threshv1 "github.com/steading-ai/thresh/gen/thresh/v1"
	"github.com/steading-ai/thresh/internal/api/request"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/schedule"
)

// Schedule is sc, a schedule of the pipeline slug names, as the API
// answers it, with its next build after now.
func Schedule(slug string, sc schedule.Schedule, now time.Time) *threshv1.Schedule {
	out := &threshv1.Schedule{
		PipelineSlug: slug, Id: sc.ID, Label: sc.Label, Cronline: sc.Cronline, Branch: sc.Branch, Commit: sc.Commit,
		Message: sc.Message, Env: sc.Env, Enabled: proto.Bool(sc.Enabled), CreatedAt: stamp(sc.CreatedAt), UpdatedAt: stamp(sc.UpdatedAt),
	}
	if c, err := schedule.ParseCron(sc.Cronline); err == nil && sc.Enabled {
		if next, ok := c.Next(now); ok {
			out.NextBuildAt = stamp(next)
		}
	}
	return out
}

// scheduleOf is m's settable fields as the domain keeps them, over was.
func scheduleOf(m *threshv1.Schedule, was schedule.Schedule) schedule.Schedule {
	was.Label, was.Cronline, was.Branch, was.Commit, was.Message = m.GetLabel(), m.GetCronline(), m.GetBranch(), m.GetCommit(), m.GetMessage()
	was.Env = m.GetEnv()
	was.Enabled = m.Enabled == nil || m.GetEnabled()
	return was
}

// unchanged reports whether an update sets every field to what it was.
func unchanged(a, b schedule.Schedule) bool {
	return a.Label == b.Label && a.Cronline == b.Cronline && a.Branch == b.Branch && a.Commit == b.Commit &&
		a.Message == b.Message && a.Enabled == b.Enabled && maps.Equal(a.Env, b.Env)
}

// scheduled reads the pipeline a schedule request names, which the call
// must see, as it must a pipeline.
func (h *Handlers) scheduled(ctx context.Context, slug string) (config.Pipeline, error) {
	if h.Schedules == nil {
		return config.Pipeline{}, connect.NewError(connect.CodeUnimplemented, errors.New("this deployment keeps no schedules: its API has no timers queue"))
	}
	if slug == "" {
		return config.Pipeline{}, request.Invalid("pipeline_slug", "pipeline_slug is required")
	}
	p, err := h.pipeline(ctx, slug)
	if err != nil {
		return config.Pipeline{}, fail(err, "pipeline_slug")
	}
	return p, nil
}

// GetSchedule implements OperatorService.
func (h *Handlers) GetSchedule(ctx context.Context, req *threshv1.GetScheduleRequest) (*threshv1.GetScheduleResponse, error) {
	p, err := h.scheduled(ctx, req.GetPipelineSlug())
	if err != nil {
		return nil, err
	}
	sc, err := h.Schedules.Get(ctx, p.ID, req.GetId())
	if err != nil {
		return nil, scheduleFail(err)
	}
	return &threshv1.GetScheduleResponse{Schedule: Schedule(p.Slug, sc, h.now())}, nil
}

// ListSchedules implements OperatorService, by ID.
func (h *Handlers) ListSchedules(ctx context.Context, req *threshv1.ListSchedulesRequest) (*threshv1.ListSchedulesResponse, error) {
	size, after, err := request.Paging(req.GetPageSize(), req.GetPageToken())
	if err != nil {
		return nil, err
	}
	p, err := h.scheduled(ctx, req.GetPipelineSlug())
	if err != nil {
		return nil, err
	}
	all, err := h.Schedules.List(ctx, p.ID)
	if err != nil {
		return nil, scheduleFail(err)
	}
	page, next := pageOf(all, func(sc schedule.Schedule) string { return sc.ID }, after, size)
	out := &threshv1.ListSchedulesResponse{NextPageToken: next}
	for _, sc := range page {
		out.Schedules = append(out.Schedules, Schedule(p.Slug, sc, h.now()))
	}
	return out, nil
}

// CreateSchedule implements OperatorService.
func (h *Handlers) CreateSchedule(ctx context.Context, req *threshv1.CreateScheduleRequest) (*threshv1.CreateScheduleResponse, error) {
	m := req.GetSchedule()
	if m == nil {
		return nil, request.Invalid("schedule", "schedule is required")
	}
	p, err := h.scheduled(ctx, m.GetPipelineSlug())
	if err != nil {
		return nil, err
	}
	var resp *threshv1.CreateScheduleResponse
	_, err = h.Schedules.Create(ctx, scheduleOf(m, schedule.Schedule{PipelineID: p.ID}), func(sc schedule.Schedule) (idempotency.Write, error) {
		resp = &threshv1.CreateScheduleResponse{Schedule: Schedule(p.Slug, sc, h.now())}
		return request.Receipt(ctx, resp)
	})
	if err != nil {
		return nil, scheduleFail(err)
	}
	return resp, nil
}

// UpdateSchedule implements OperatorService: the fields update_mask
// names, or those the request sets.
func (h *Handlers) UpdateSchedule(ctx context.Context, req *threshv1.UpdateScheduleRequest) (*threshv1.UpdateScheduleResponse, error) {
	if req.GetSchedule() == nil {
		return nil, request.Invalid("schedule", "schedule is required")
	}
	p, err := h.scheduled(ctx, req.GetSchedule().GetPipelineSlug())
	if err != nil {
		return nil, err
	}
	var resp *threshv1.UpdateScheduleResponse
	for range attempts {
		var was schedule.Schedule
		if was, err = h.Schedules.Get(ctx, p.ID, req.GetSchedule().GetId()); err != nil {
			break
		}
		m := Schedule(p.Slug, was, h.now())
		if err = merge(m, req.GetSchedule(), req.GetUpdateMask().GetPaths(), "schedule",
			[]string{"label", "cronline", "branch", "commit", "message", "env", "enabled"},
			[]string{"pipeline_slug", "id"}); err != nil {
			return nil, err
		}
		next := scheduleOf(m, was)
		if unchanged(next, was) {
			// Writing it would only drop its timers in flight.
			return &threshv1.UpdateScheduleResponse{Schedule: Schedule(p.Slug, was, h.now())}, nil
		}
		_, err = h.Schedules.Update(ctx, next, func(sc schedule.Schedule) (idempotency.Write, error) {
			resp = &threshv1.UpdateScheduleResponse{Schedule: Schedule(p.Slug, sc, h.now())}
			return request.Receipt(ctx, resp)
		})
		if !errors.Is(err, schedule.ErrStale) {
			break
		}
	}
	if err != nil {
		return nil, scheduleFail(err)
	}
	return resp, nil
}

// DeleteSchedule implements OperatorService.
func (h *Handlers) DeleteSchedule(ctx context.Context, req *threshv1.DeleteScheduleRequest) (*threshv1.DeleteScheduleResponse, error) {
	p, err := h.scheduled(ctx, req.GetPipelineSlug())
	if err != nil {
		return nil, err
	}
	var resp *threshv1.DeleteScheduleResponse
	if err := h.Schedules.Delete(ctx, p.ID, req.GetId(), deleted(ctx, &resp, &threshv1.DeleteScheduleResponse{})); err != nil {
		return nil, scheduleFail(err)
	}
	return resp, nil
}

// scheduleFail maps a schedule use case's error to the API's.
func scheduleFail(err error) error {
	switch {
	case errors.Is(err, schedule.ErrInvalid):
		return rpcerror.New(surfacev1.CommonReason_COMMON_REASON_INVALID_ARGUMENT, err.Error(), rpcerror.WithMetadata("field", "schedule"), rpcerror.WithCause(err))
	case errors.Is(err, schedule.ErrNotFound):
		return rpcerror.New(surfacev1.CommonReason_COMMON_REASON_NOT_FOUND, "no such schedule", rpcerror.WithMetadata("field", "id"), rpcerror.WithCause(err))
	case errors.Is(err, schedule.ErrLimit):
		return rpcerror.New(surfacev1.CommonReason_COMMON_REASON_RESOURCE_EXHAUSTED, err.Error(), rpcerror.WithCause(err))
	case errors.Is(err, schedule.ErrStale):
		return rpcerror.New(surfacev1.CommonReason_COMMON_REASON_REVISION_CONFLICT, "another write kept changing it; send the request again", rpcerror.WithCause(err))
	}
	return rpcerror.From(err)
}
