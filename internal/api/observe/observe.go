// Package observe serves the native API's LogService, EventService and
// ArtifactService (proto/thresh/v1/observe_service.proto) over the read
// use cases of internal/domain/observe. The two Watch procedures stream
// within the REST STREAM limits of docs/adr/0006-ingress-and-native-api.md:
// a heartbeat carrying the cursor at least every minute, and an end with
// the cursor before the stream's time runs out.
package observe

import (
	"context"
	"encoding/base64"
	"errors"
	"strings"
	"time"

	"connectrpc.com/connect/v2"
	surfacev1 "github.com/steading-ai/workshop/gen/steading/surface/v1"
	"github.com/steading-ai/workshop/rpcerror"
	"google.golang.org/protobuf/types/known/timestamppb"

	threshv1 "github.com/steading-ai/thresh/gen/thresh/v1"
	"github.com/steading-ai/thresh/gen/thresh/v1/threshv1connect"
	"github.com/steading-ai/thresh/internal/domain/artifact"
	"github.com/steading-ai/thresh/internal/domain/event"
	"github.com/steading-ai/thresh/internal/domain/observe"
	"github.com/steading-ai/thresh/internal/domain/state"
)

// MaxLogBytes is the most bytes GetLog returns, and the most one WatchLog
// message carries.
const MaxLogBytes = 1 << 20

// Defaults of the streams' timing.
const (
	// DefaultPoll is how long a Watch waits when it has read everything:
	// the interval at which the agent uploads log chunks, and at which
	// an event watch reads its log (docs/adr/0003-events-and-deadlines.md
	// "Event history").
	DefaultPoll = time.Second
	// DefaultHeartbeat is the longest a Watch goes without sending, under
	// the Regional REST API's 5-minute idle timeout.
	DefaultHeartbeat = 30 * time.Second
	// DefaultMaxStream is how long a Watch runs before it ends with its
	// cursor, under REST STREAM's 15 minutes.
	DefaultMaxStream = 14 * time.Minute
)

// Handlers implements the three services.
type Handlers struct {
	Service *observe.Service
	// Viewer is who the call's token lets see what.
	Viewer func(ctx context.Context) observe.Viewer
	// Poll, Heartbeat and MaxStream time the Watch procedures; the
	// defaults when 0.
	Poll, Heartbeat, MaxStream time.Duration
	// Now is the clock; time.Now when nil.
	Now func() time.Time
}

var (
	_ threshv1connect.LogServiceHandler      = (*Handlers)(nil)
	_ threshv1connect.EventServiceHandler    = (*Handlers)(nil)
	_ threshv1connect.ArtifactServiceHandler = (*Handlers)(nil)
)

func (h *Handlers) now() time.Time {
	if h.Now != nil {
		return h.Now()
	}
	return time.Now()
}

func or(d, def time.Duration) time.Duration {
	if d > 0 {
		return d
	}
	return def
}

// GetLog implements threshv1connect.LogServiceHandler.
func (h *Handlers) GetLog(ctx context.Context, req *threshv1.GetLogRequest) (*threshv1.GetLogResponse, error) {
	switch {
	case req.GetOffset() < 0:
		return nil, invalid("offset", "offset is negative")
	case req.GetMaxBytes() < 0:
		return nil, invalid("max_bytes", "max_bytes is negative")
	}
	limit := uint64(MaxLogBytes)
	if n := req.GetMaxBytes(); n > 0 && n < MaxLogBytes {
		limit = uint64(n)
	}
	p, err := h.Service.ReadLog(ctx, h.Viewer(ctx), req.GetJobId(), uint64(req.GetOffset()), "", limit)
	if err != nil {
		return nil, fail(err, "job_id")
	}
	resp := &threshv1.GetLogResponse{
		Content: p.Data, NextOffset: int64(p.Next), Cursor: p.Cursor, Complete: p.Complete,
	}
	for _, g := range p.Gaps {
		resp.Gaps = append(resp.Gaps, &threshv1.LogGap{Offset: int64(g.Offset), Size: int64(g.End - g.Offset)})
	}
	return resp, nil
}

// WatchLog implements threshv1connect.LogServiceHandler: it sends the log
// in order from after, holding at a gap a chunk may still fill, and ends
// once the job's log is complete.
func (h *Handlers) WatchLog(ctx context.Context, req *threshv1.WatchLogRequest, stream threshv1connect.LogServiceWatchLogServerStream) error {
	v := h.Viewer(ctx)
	cursor := req.GetAfter()
	t, err := h.Service.TailLog(ctx, v, req.GetJobId(), cursor, MaxLogBytes)
	if err != nil {
		return fail(err, "job_id")
	}
	w := h.watch(ctx)
	for {
		for _, p := range t.Pieces {
			if err := stream.Send(&threshv1.WatchLogResponse{Cursor: p.Cursor, Offset: int64(p.Offset), Content: p.Data}); err != nil {
				return err
			}
			w.sent()
		}
		cursor = t.Cursor
		if t.Complete {
			return nil
		}
		done, err := w.wait(len(t.Pieces) == 0, func() error { return stream.Send(&threshv1.WatchLogResponse{Cursor: cursor}) })
		if done || err != nil {
			return err
		}
		if t, err = h.Service.TailLog(ctx, v, req.GetJobId(), cursor, MaxLogBytes); err != nil {
			return fail(err, "job_id")
		}
	}
}

// eventPage is how many events a watch reads at once.
const eventPage = 100

// WatchEvents implements threshv1connect.EventServiceHandler.
func (h *Handlers) WatchEvents(ctx context.Context, req *threshv1.WatchEventsRequest, stream threshv1connect.EventServiceWatchEventsServerStream) error {
	s, err := h.Service.Watch(ctx, h.Viewer(ctx), observe.EventFilter{BuildID: req.GetBuildId(), PipelineSlug: req.GetPipelineSlug()})
	if err != nil {
		return fail(err, "build_id")
	}
	cursor := req.GetAfter()
	w := h.watch(ctx)
	for {
		p, err := h.Service.ReadEvents(ctx, s, cursor, eventPage)
		if err != nil {
			return fail(err, "after")
		}
		for _, c := range p.Changes {
			if err := stream.Send(&threshv1.WatchEventsResponse{Cursor: c.Cursor, Event: eventOf(c, s.Pipeline.Slug)}); err != nil {
				return err
			}
			w.sent()
		}
		idle := p.Cursor == cursor
		cursor = p.Cursor
		done, err := w.wait(idle, func() error { return stream.Send(&threshv1.WatchEventsResponse{Cursor: cursor}) })
		if done || err != nil {
			return err
		}
	}
}

// watch times one Watch: when it last sent, and when it must end.
type watch struct {
	h        *Handlers
	ctx      context.Context
	end      time.Time
	lastSent time.Time
}

func (h *Handlers) watch(ctx context.Context) *watch {
	now := h.now()
	return &watch{h: h, ctx: ctx, end: now.Add(or(h.MaxStream, DefaultMaxStream)), lastSent: now}
}

func (w *watch) sent() { w.lastSent = w.h.now() }

// wait runs between reads. It sends a heartbeat when the stream has sent
// nothing for the heartbeat interval, which a read that only moved the
// cursor past what the watch filters out also counts as, and waits one
// poll interval when the last read found nothing. It reports done, after
// sending the heartbeat, once the stream's time is up, so the stream ends
// with its cursor however busy it is.
func (w *watch) wait(idle bool, heartbeat func() error) (bool, error) {
	now := w.h.now()
	if !now.Before(w.end) {
		return true, heartbeat()
	}
	if now.Sub(w.lastSent) >= or(w.h.Heartbeat, DefaultHeartbeat) {
		if err := heartbeat(); err != nil {
			return true, err
		}
		w.lastSent = now
	}
	if !idle {
		return false, nil
	}
	t := time.NewTimer(min(or(w.h.Poll, DefaultPoll), w.end.Sub(now)))
	defer t.Stop()
	select {
	case <-w.ctx.Done():
		return true, w.ctx.Err()
	case <-t.C:
		return false, nil
	}
}

// ListArtifacts implements threshv1connect.ArtifactServiceHandler.
func (h *Handlers) ListArtifacts(ctx context.Context, req *threshv1.ListArtifactsRequest) (*threshv1.ListArtifactsResponse, error) {
	size := int(req.GetPageSize())
	switch {
	case size < 0:
		return nil, invalid("page_size", "page_size is negative")
	case size == 0 || size > maxPage:
		size = maxPage
	}
	start, err := pageStart(req.GetPageToken())
	if err != nil {
		return nil, invalid("page_token", "page_token is not one ListArtifacts returned")
	}
	as, err := h.Service.ListArtifacts(ctx, h.Viewer(ctx), req.GetBuildId(), observe.ArtifactFilter{JobID: req.GetJobId(), PathGlob: req.GetPathGlob()})
	if err != nil {
		return nil, fail(err, "build_id")
	}
	resp := &threshv1.ListArtifactsResponse{}
	for _, a := range as {
		if len(resp.Artifacts) == size {
			resp.NextPageToken = pageToken(resp.Artifacts[size-1])
			break
		}
		if start != "" && a.Path+"\x00"+a.ID <= start {
			continue
		}
		resp.Artifacts = append(resp.Artifacts, artifactOf(a))
	}
	return resp, nil
}

// maxPage is ListArtifacts' max_page_size.
const maxPage = 100

// pageToken resumes a list after a, which it names by path and ID, the
// list's order.
func pageToken(a *threshv1.Artifact) string {
	return base64.RawURLEncoding.EncodeToString([]byte(a.GetPath() + "\x00" + a.GetArtifactId()))
}

func pageStart(token string) (string, error) {
	if token == "" {
		return "", nil
	}
	b, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil || !strings.Contains(string(b), "\x00") {
		return "", errors.New("observe: not a page token")
	}
	return string(b), nil
}

// GetArtifactDownloadUrl implements threshv1connect.ArtifactServiceHandler.
func (h *Handlers) GetArtifactDownloadUrl(ctx context.Context, req *threshv1.GetArtifactDownloadUrlRequest) (*threshv1.GetArtifactDownloadUrlResponse, error) {
	d, err := h.Service.DownloadURL(ctx, h.Viewer(ctx), req.GetBuildId(), req.GetArtifactId())
	if errors.Is(err, observe.ErrNotDownloadable) {
		return nil, rpcerror.New(surfacev1.CommonReason_COMMON_REASON_INVALID_ARGUMENT,
			"the artifact has no download: its upload didn't finish, or the job stored it elsewhere",
			rpcerror.WithCode(connect.CodeFailedPrecondition), rpcerror.WithMetadata("field", "artifact_id"))
	}
	if err != nil {
		return nil, fail(err, "artifact_id")
	}
	return &threshv1.GetArtifactDownloadUrlResponse{Url: d.URL, ExpiresAt: timestamppb.New(d.ExpiresAt)}, nil
}

func invalid(field, msg string) error {
	return rpcerror.New(surfacev1.CommonReason_COMMON_REASON_INVALID_ARGUMENT, msg, rpcerror.WithMetadata("field", field))
}

// fail answers a use case's error. Something missing and something the
// token may not see are answered alike (docs/security.md "Isolation").
func fail(err error, field string) error {
	switch {
	case errors.Is(err, observe.ErrNotFound):
		return rpcerror.New(surfacev1.CommonReason_COMMON_REASON_NOT_FOUND, "no such "+strings.TrimSuffix(field, "_id")+" that this token can read",
			rpcerror.WithMetadata("field", field), rpcerror.WithCause(err))
	case errors.Is(err, event.ErrExpired):
		return rpcerror.New(surfacev1.CommonReason_COMMON_REASON_INVALID_ARGUMENT,
			"the events after this cursor have expired; watch again with an empty after",
			rpcerror.WithCode(connect.CodeOutOfRange), rpcerror.WithMetadata("field", "after"), rpcerror.WithCause(err))
	case errors.Is(err, observe.ErrInvalid):
		msg := strings.TrimPrefix(err.Error(), observe.ErrInvalid.Error()+": ")
		return rpcerror.New(surfacev1.CommonReason_COMMON_REASON_INVALID_ARGUMENT, invalidMessage(msg), rpcerror.WithCause(err))
	}
	return rpcerror.From(err)
}

// invalidMessage is the caller's message for an invalid request, without
// the domain's wrapping.
func invalidMessage(msg string) string {
	switch {
	case strings.Contains(msg, "cursor"):
		return "after is not a cursor this procedure returned"
	case strings.Contains(msg, "path_glob"):
		return "path_glob is not a pattern"
	}
	return msg
}

func ts(t time.Time) *timestamppb.Timestamp {
	if t.IsZero() {
		return nil
	}
	return timestamppb.New(t)
}

func eventOf(c observe.Change, slug string) *threshv1.Event {
	e := &threshv1.Event{OccurredAt: ts(c.Event.OccurredAt)}
	switch {
	case c.Build != nil:
		b := c.Build
		pb := &threshv1.Build{
			BuildId: b.ID, PipelineSlug: slug, Number: int64(b.Number), Commit: b.Commit, Branch: b.Branch, Message: b.Message,
			State:     threshv1.BuildState(threshv1.BuildState_value["BUILD_STATE_"+strings.ToUpper(string(b.State))]),
			CreatedAt: ts(b.CreatedAt),
		}
		if c.Event.Kind == event.KindBuild && state.Build.Terminal(b.State) {
			pb.FinishedAt = ts(c.Event.OccurredAt)
		}
		e.Subject = &threshv1.Event_Build{Build: pb}
	case c.Job != nil:
		j := c.Job
		pj := &threshv1.Job{
			JobId: j.ID, BuildId: j.BuildID, StepKey: j.StepKey, Label: j.Label, Type: jobType(j.Type), Attempt: int32(j.Attempt), RetryOf: j.RetryOf, QueueId: j.QueueID, EnvironmentId: j.EnvID,
			State:     threshv1.JobState(threshv1.JobState_value["JOB_STATE_"+strings.ToUpper(string(j.State))]),
			StartedAt: ts(j.StartedAt), FinishedAt: ts(j.FinishedAt),
		}
		if j.ExitStatus != nil {
			n := int32(*j.ExitStatus)
			pj.ExitStatus = &n
		}
		e.Subject = &threshv1.Event_Job{Job: pj}
	}
	return e
}

func jobType(kind string) threshv1.JobType {
	switch kind {
	case "command":
		return threshv1.JobType_JOB_TYPE_COMMAND
	case "wait":
		return threshv1.JobType_JOB_TYPE_WAIT
	case "block", "input":
		return threshv1.JobType_JOB_TYPE_BLOCK
	case "trigger":
		return threshv1.JobType_JOB_TYPE_TRIGGER
	}
	return threshv1.JobType_JOB_TYPE_UNSPECIFIED
}

func artifactOf(a artifact.Artifact) *threshv1.Artifact {
	st := threshv1.ArtifactState_ARTIFACT_STATE_NEW
	switch a.State {
	case artifact.Finished:
		st = threshv1.ArtifactState_ARTIFACT_STATE_FINISHED
	case artifact.Error:
		st = threshv1.ArtifactState_ARTIFACT_STATE_ERROR
	}
	return &threshv1.Artifact{
		ArtifactId: a.ID, BuildId: a.BuildID, JobId: a.JobID, Path: a.Path, SizeBytes: a.FileSize,
		Sha256: a.Sha256Sum, State: st, CreatedAt: ts(a.CreatedAt),
	}
}
