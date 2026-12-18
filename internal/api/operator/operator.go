// Package operator serves OperatorService's configuration procedures and
// CapacityService over the domain's use cases: internal/domain/config for
// clusters, queues, pipelines and limits, internal/domain/capacity for
// usage, and internal/domain/spending for the estimate. The seed file
// calls the same use cases, so a change validates alike from either (R30).
package operator

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"time"

	surfacev1 "github.com/steading-ai/workshop/gen/steading/surface/v1"
	"github.com/steading-ai/workshop/idempotency"
	"github.com/steading-ai/workshop/rpcerror"
	"google.golang.org/protobuf/proto"

	threshv1 "github.com/steading-ai/thresh/gen/thresh/v1"
	"github.com/steading-ai/thresh/gen/thresh/v1/threshv1connect"
	"github.com/steading-ai/thresh/internal/api/request"
	"github.com/steading-ai/thresh/internal/domain/agent"
	"github.com/steading-ai/thresh/internal/domain/capacity"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/observe"
	"github.com/steading-ai/thresh/internal/domain/schedule"
	"github.com/steading-ai/thresh/internal/domain/secret"
	"github.com/steading-ai/thresh/internal/domain/spending"
)

// attempts bounds the re-reads of an update that lost a race.
const attempts = 5

// Tokens serves the token procedures: *api.Operator.
type Tokens interface {
	CreateToken(ctx context.Context, req *threshv1.CreateTokenRequest) (*threshv1.CreateTokenResponse, error)
	ListTokens(ctx context.Context, req *threshv1.ListTokensRequest) (*threshv1.ListTokensResponse, error)
	RevokeToken(ctx context.Context, req *threshv1.RevokeTokenRequest) (*threshv1.RevokeTokenResponse, error)
}

// Handlers serves OperatorService and CapacityService.
type Handlers struct {
	threshv1connect.UnimplementedOperatorServiceHandler
	Tokens  Tokens
	Config  *config.Service
	Envs    *agent.Service
	Secrets *secret.Service
	// Schedules keeps pipelines' schedules; a call to one without it is
	// unimplemented.
	Schedules *schedule.Service
	Usage     capacity.UsageStore
	Spending  spending.Store
	// Viewer is what the call's token may read; api.Viewer.
	Viewer func(ctx context.Context) observe.Viewer
	// Now is the clock that picks the spending month; time.Now when nil.
	Now func() time.Time
}

var (
	_ threshv1connect.OperatorServiceHandler = (*Handlers)(nil)
	_ threshv1connect.CapacityServiceHandler = (*Handlers)(nil)
)

func (h *Handlers) now() time.Time {
	if h.Now != nil {
		return h.Now()
	}
	return time.Now()
}

// CreateToken implements OperatorService.
func (h *Handlers) CreateToken(ctx context.Context, req *threshv1.CreateTokenRequest) (*threshv1.CreateTokenResponse, error) {
	return h.Tokens.CreateToken(ctx, req)
}

// ListTokens implements OperatorService.
func (h *Handlers) ListTokens(ctx context.Context, req *threshv1.ListTokensRequest) (*threshv1.ListTokensResponse, error) {
	return h.Tokens.ListTokens(ctx, req)
}

// RevokeToken implements OperatorService.
func (h *Handlers) RevokeToken(ctx context.Context, req *threshv1.RevokeTokenRequest) (*threshv1.RevokeTokenResponse, error) {
	return h.Tokens.RevokeToken(ctx, req)
}

// GetCluster implements OperatorService.
func (h *Handlers) GetCluster(ctx context.Context, req *threshv1.GetClusterRequest) (*threshv1.GetClusterResponse, error) {
	c, err := h.Config.Cluster(ctx, req.GetClusterId())
	if err != nil {
		return nil, fail(err, "cluster_id")
	}
	return &threshv1.GetClusterResponse{Cluster: Cluster(c)}, nil
}

// ListClusters implements OperatorService, in order of creation.
func (h *Handlers) ListClusters(ctx context.Context, req *threshv1.ListClustersRequest) (*threshv1.ListClustersResponse, error) {
	size, after, err := request.Paging(req.GetPageSize(), req.GetPageToken())
	if err != nil {
		return nil, err
	}
	all, err := h.Config.Clusters(ctx)
	if err != nil {
		return nil, fail(err, "")
	}
	page, next := pageOf(all, func(c config.Cluster) string { return c.ID }, after, size)
	out := &threshv1.ListClustersResponse{NextPageToken: next}
	for _, c := range page {
		out.Clusters = append(out.Clusters, Cluster(c))
	}
	return out, nil
}

// CreateCluster implements OperatorService.
func (h *Handlers) CreateCluster(ctx context.Context, req *threshv1.CreateClusterRequest) (*threshv1.CreateClusterResponse, error) {
	if req.GetCluster() == nil {
		return nil, request.Invalid("cluster", "cluster is required")
	}
	var resp *threshv1.CreateClusterResponse
	_, err := h.Config.CreateCluster(ctx, clusterOf(req.GetCluster(), config.Cluster{}), func(c config.Cluster) (idempotency.Write, error) {
		resp = &threshv1.CreateClusterResponse{Cluster: Cluster(c)}
		return request.Receipt(ctx, resp)
	})
	if err != nil {
		return nil, fail(err, "cluster")
	}
	return resp, nil
}

// UpdateCluster implements OperatorService: the fields update_mask names,
// or those the request sets.
func (h *Handlers) UpdateCluster(ctx context.Context, req *threshv1.UpdateClusterRequest) (*threshv1.UpdateClusterResponse, error) {
	if req.GetCluster() == nil {
		return nil, request.Invalid("cluster", "cluster is required")
	}
	var resp *threshv1.UpdateClusterResponse
	err := retry(func() error {
		was, err := h.Config.Cluster(ctx, req.GetCluster().GetClusterId())
		if err != nil {
			return err
		}
		m := Cluster(was)
		if err := merge(m, req.GetCluster(), req.GetUpdateMask().GetPaths(), "cluster", []string{"name", "description"}, []string{"cluster_id"}); err != nil {
			return err
		}
		_, err = h.Config.UpdateCluster(ctx, clusterOf(m, was), func(c config.Cluster) (idempotency.Write, error) {
			resp = &threshv1.UpdateClusterResponse{Cluster: Cluster(c)}
			return request.Receipt(ctx, resp)
		})
		return err
	})
	if err != nil {
		return nil, fail(err, "cluster.cluster_id")
	}
	return resp, nil
}

// GetQueue implements OperatorService.
func (h *Handlers) GetQueue(ctx context.Context, req *threshv1.GetQueueRequest) (*threshv1.GetQueueResponse, error) {
	q, err := h.Config.Queue(ctx, req.GetQueueId())
	if err != nil {
		return nil, fail(err, "queue_id")
	}
	return &threshv1.GetQueueResponse{Queue: Queue(q)}, nil
}

// ListQueues implements OperatorService, in order of creation.
func (h *Handlers) ListQueues(ctx context.Context, req *threshv1.ListQueuesRequest) (*threshv1.ListQueuesResponse, error) {
	size, after, err := request.Paging(req.GetPageSize(), req.GetPageToken())
	if err != nil {
		return nil, err
	}
	if id := req.GetClusterId(); id != "" {
		if _, err := h.Config.Cluster(ctx, id); err != nil {
			return nil, fail(err, "cluster_id")
		}
	}
	all, err := h.queues(ctx, req.GetClusterId())
	if err != nil {
		return nil, fail(err, "cluster_id")
	}
	page, next := pageOf(all, func(q config.Queue) string { return q.ID }, after, size)
	out := &threshv1.ListQueuesResponse{NextPageToken: next}
	for _, q := range page {
		out.Queues = append(out.Queues, Queue(q))
	}
	return out, nil
}

// queues lists clusterID's queues, or every cluster's for an empty one.
func (h *Handlers) queues(ctx context.Context, clusterID string) ([]config.Queue, error) {
	if clusterID != "" {
		return h.Config.Queues(ctx, clusterID)
	}
	clusters, err := h.Config.Clusters(ctx)
	if err != nil {
		return nil, err
	}
	var out []config.Queue
	for _, c := range clusters {
		qs, err := h.Config.Queues(ctx, c.ID)
		if err != nil {
			return nil, err
		}
		out = append(out, qs...)
	}
	return out, nil
}

// CreateQueue implements OperatorService. A new queue has no limit and no
// price until SetLimits and SetPrices give it them.
func (h *Handlers) CreateQueue(ctx context.Context, req *threshv1.CreateQueueRequest) (*threshv1.CreateQueueResponse, error) {
	if req.GetQueue() == nil {
		return nil, request.Invalid("queue", "queue is required")
	}
	var resp *threshv1.CreateQueueResponse
	_, err := h.Config.CreateQueue(ctx, queueOf(req.GetQueue(), config.Queue{}), func(q config.Queue) (idempotency.Write, error) {
		resp = &threshv1.CreateQueueResponse{Queue: Queue(q)}
		return request.Receipt(ctx, resp)
	})
	if err != nil {
		return nil, fail(err, "queue")
	}
	return resp, nil
}

// UpdateQueue implements OperatorService: the fields update_mask names,
// or those the request sets. A template it names is replaced whole; the
// queue's limit and price stay as they are.
func (h *Handlers) UpdateQueue(ctx context.Context, req *threshv1.UpdateQueueRequest) (*threshv1.UpdateQueueResponse, error) {
	if req.GetQueue() == nil {
		return nil, request.Invalid("queue", "queue is required")
	}
	var resp *threshv1.UpdateQueueResponse
	err := retry(func() error {
		was, err := h.Config.Queue(ctx, req.GetQueue().GetQueueId())
		if err != nil {
			return err
		}
		m := Queue(was)
		if err := merge(m, req.GetQueue(), req.GetUpdateMask().GetPaths(), "queue",
			[]string{"description", "template", "cluster_default"}, []string{"queue_id", "cluster_id", "key"}); err != nil {
			return err
		}
		_, err = h.Config.UpdateQueue(ctx, queueOf(m, was), func(q config.Queue) (idempotency.Write, error) {
			resp = &threshv1.UpdateQueueResponse{Queue: Queue(q)}
			return request.Receipt(ctx, resp)
		})
		return err
	})
	if err != nil {
		return nil, fail(err, "queue.queue_id")
	}
	return resp, nil
}

// GetPipeline implements OperatorService.
func (h *Handlers) GetPipeline(ctx context.Context, req *threshv1.GetPipelineRequest) (*threshv1.GetPipelineResponse, error) {
	p, err := h.pipeline(ctx, req.GetSlug())
	if err != nil {
		return nil, fail(err, "slug")
	}
	return &threshv1.GetPipelineResponse{Pipeline: Pipeline(p)}, nil
}

// pipeline returns the pipeline slug names, if the call's token may see
// it; one it may not is answered as one that doesn't exist. Only read and
// submit tokens may be restricted (apitoken.Service.Issue), so the check
// decides only CapacityService's reads; the operate procedures keep it
// as a second line.
func (h *Handlers) pipeline(ctx context.Context, slug string) (config.Pipeline, error) {
	if !h.Viewer(ctx).Sees(slug) {
		return config.Pipeline{}, fmt.Errorf("pipeline %q: %w", slug, config.ErrNotFound)
	}
	return h.Config.Store.PipelineSlugged(ctx, slug)
}

// ListPipelines implements OperatorService, in order of creation.
func (h *Handlers) ListPipelines(ctx context.Context, req *threshv1.ListPipelinesRequest) (*threshv1.ListPipelinesResponse, error) {
	size, after, err := request.Paging(req.GetPageSize(), req.GetPageToken())
	if err != nil {
		return nil, err
	}
	if id := req.GetClusterId(); id != "" {
		if _, err := h.Config.Cluster(ctx, id); err != nil {
			return nil, fail(err, "cluster_id")
		}
	}
	all, err := h.Config.Pipelines(ctx)
	if err != nil {
		return nil, fail(err, "")
	}
	v := h.Viewer(ctx)
	all = slices.DeleteFunc(all, func(p config.Pipeline) bool {
		return !v.Sees(p.Slug) || req.GetClusterId() != "" && p.ClusterID != req.GetClusterId()
	})
	page, next := pageOf(all, func(p config.Pipeline) string { return p.ID }, after, size)
	out := &threshv1.ListPipelinesResponse{NextPageToken: next}
	for _, p := range page {
		out.Pipelines = append(out.Pipelines, Pipeline(p))
	}
	return out, nil
}

// CreatePipeline implements OperatorService. A new pipeline has no limit
// until SetLimits gives it one.
func (h *Handlers) CreatePipeline(ctx context.Context, req *threshv1.CreatePipelineRequest) (*threshv1.CreatePipelineResponse, error) {
	if req.GetPipeline() == nil {
		return nil, request.Invalid("pipeline", "pipeline is required")
	}
	var resp *threshv1.CreatePipelineResponse
	_, err := h.Config.CreatePipeline(ctx, pipelineOf(req.GetPipeline(), config.Pipeline{}), func(p config.Pipeline) (idempotency.Write, error) {
		resp = &threshv1.CreatePipelineResponse{Pipeline: Pipeline(p)}
		return request.Receipt(ctx, resp)
	})
	if err != nil {
		return nil, fail(err, "pipeline")
	}
	return resp, nil
}

// UpdatePipeline implements OperatorService: the fields update_mask
// names, or those the request sets. Its limit stays as it is.
func (h *Handlers) UpdatePipeline(ctx context.Context, req *threshv1.UpdatePipelineRequest) (*threshv1.UpdatePipelineResponse, error) {
	if req.GetPipeline() == nil {
		return nil, request.Invalid("pipeline", "pipeline is required")
	}
	var resp *threshv1.UpdatePipelineResponse
	err := retry(func() error {
		was, err := h.pipeline(ctx, req.GetPipeline().GetSlug())
		if err != nil {
			return err
		}
		m := Pipeline(was)
		if err := merge(m, req.GetPipeline(), req.GetUpdateMask().GetPaths(), "pipeline",
			[]string{
				"name", "repository", "default_branch", "steps", "priority",
				"default_timeout_minutes", "maximum_timeout_minutes", "oidc_audiences",
				"skip_queued_branch_builds", "skip_queued_branch_builds_filter",
				"cancel_running_branch_builds", "cancel_running_branch_builds_filter",
			}, []string{"slug", "cluster_id"}); err != nil {
			return err
		}
		_, err = h.Config.UpdatePipeline(ctx, pipelineOf(m, was), func(p config.Pipeline) (idempotency.Write, error) {
			resp = &threshv1.UpdatePipelineResponse{Pipeline: Pipeline(p)}
			return request.Receipt(ctx, resp)
		})
		return err
	})
	if err != nil {
		return nil, fail(err, "pipeline.slug")
	}
	return resp, nil
}

// maxEntries is the most limits or prices one SetLimits or SetPrices
// sets.
const maxEntries = 100

// entry is one write of SetLimits or SetPrices: field names it in the
// request, check reads and validates it before any entry is written, and
// do writes it with the receipt w gives.
type entry struct {
	field string
	check func() error
	do    func(w write) error
}

// SetLimits implements OperatorService. It checks every limit before
// writing any, then writes each on its own, in the request's order, with
// the call's receipt on the last: a write that fails part way, which only
// a concurrent change can cause, leaves the earlier limits set, and a
// retry sets them again to the same values.
func (h *Handlers) SetLimits(ctx context.Context, req *threshv1.SetLimitsRequest) (*threshv1.SetLimitsResponse, error) {
	if n := len(req.GetLimits()); n == 0 || n > maxEntries {
		return nil, request.Invalid("limits", fmt.Sprintf("limits must name 1 to %d limits, not %d", maxEntries, n))
	}
	resp := &threshv1.SetLimitsResponse{}
	entries := make([]entry, 0, len(req.GetLimits()))
	for i, l := range req.GetLimits() {
		field := "limits[" + strconv.Itoa(i) + "]"
		n := int(l.GetMaxEnvironments())
		switch l.GetScope() {
		case threshv1.LimitScope_LIMIT_SCOPE_GLOBAL:
			if l.MaxEnvironments == nil {
				return nil, request.Invalid(field+".max_environments", "the global limit can't be cleared")
			}
			change := func(g *config.GlobalLimits) { g.Environments = n }
			resp.Limits = append(resp.Limits, limit(l.GetScope(), "", "", n))
			entries = append(entries, entry{
				field: field,
				check: func() error {
					g := config.GlobalLimits{}
					change(&g)
					return g.Validate()
				},
				do: func(w write) error { return h.global(ctx, change, true, w) },
			})
		case threshv1.LimitScope_LIMIT_SCOPE_QUEUE:
			id := l.GetQueueId()
			change := func(q *config.Queue) { q.Limit = config.Limit(n) }
			resp.Limits = append(resp.Limits, limit(l.GetScope(), id, "", n))
			entries = append(entries, entry{
				field: field + ".queue_id",
				check: func() error { return h.checkQueue(ctx, id, change) },
				do:    func(w write) error { return h.queue(ctx, id, change, w) },
			})
		case threshv1.LimitScope_LIMIT_SCOPE_PIPELINE:
			slug := l.GetPipelineSlug()
			change := func(p *config.Pipeline) { p.Limit = config.Limit(n) }
			resp.Limits = append(resp.Limits, limit(l.GetScope(), "", slug, n))
			entries = append(entries, entry{
				field: field + ".pipeline_slug",
				check: func() error {
					p, err := h.pipeline(ctx, slug)
					if err != nil {
						return err
					}
					change(&p)
					return p.Validate()
				},
				do: func(w write) error { return h.updatePipeline(ctx, slug, change, w) },
			})
		default:
			return nil, request.Invalid(field+".scope", "scope must be global, queue or pipeline")
		}
	}
	if err := h.each(ctx, entries, resp); err != nil {
		return nil, err
	}
	return resp, nil
}

// SetPrices implements OperatorService: every price checked, then one
// write a queue, as SetLimits does.
func (h *Handlers) SetPrices(ctx context.Context, req *threshv1.SetPricesRequest) (*threshv1.SetPricesResponse, error) {
	if n := len(req.GetPrices()); n == 0 || n > maxEntries {
		return nil, request.Invalid("prices", fmt.Sprintf("prices must name 1 to %d queues, not %d", maxEntries, n))
	}
	resp := &threshv1.SetPricesResponse{}
	entries := make([]entry, 0, len(req.GetPrices()))
	for i, p := range req.GetPrices() {
		id, micros := p.GetQueueId(), p.GetHourlyMicros()
		change := func(q *config.Queue) { q.Template.HourlyPriceMicros = micros }
		resp.Prices = append(resp.Prices, &threshv1.QueuePrice{QueueId: id, HourlyMicros: micros})
		entries = append(entries, entry{
			field: "prices[" + strconv.Itoa(i) + "].queue_id",
			check: func() error { return h.checkQueue(ctx, id, change) },
			do:    func(w write) error { return h.queue(ctx, id, change, w) },
		})
	}
	if err := h.each(ctx, entries, resp); err != nil {
		return nil, err
	}
	return resp, nil
}

// checkQueue reports whether queue id exists and would be valid changed
// by change.
func (h *Handlers) checkQueue(ctx context.Context, id string, change func(*config.Queue)) error {
	q, err := h.Config.Queue(ctx, id)
	if err != nil {
		return err
	}
	change(&q)
	return q.Validate()
}

// SetSpendingLimit implements OperatorService. The response is the
// month's estimate as it stood, against the new limit.
func (h *Handlers) SetSpendingLimit(ctx context.Context, req *threshv1.SetSpendingLimitRequest) (*threshv1.SetSpendingLimitResponse, error) {
	if req.GetLimitMicros() < 0 {
		return nil, request.Invalid("limit_micros", "limit_micros is negative")
	}
	st, err := spending.StatusAt(ctx, h.Spending, h.now())
	if err != nil {
		return nil, fail(err, "")
	}
	st.LimitMicros = limitMicros(req)
	resp := &threshv1.SetSpendingLimitResponse{Estimate: estimate(st)}
	err = h.global(ctx, func(g *config.GlobalLimits) { g.SpendingMicros = limitMicros(req) }, false, func() (idempotency.Write, error) {
		return request.Receipt(ctx, resp)
	})
	if err != nil {
		return nil, fail(err, "")
	}
	return resp, nil
}

// limitMicros is req's spending limit, nil when it clears the limit; a
// limit of 0 admits no spending.
func limitMicros(req *threshv1.SetSpendingLimitRequest) *int64 {
	if req.LimitMicros == nil {
		return nil
	}
	return new(req.GetLimitMicros())
}

// GetLimits implements CapacityService. The global limit is its
// counter's, which a reservation checks.
func (h *Handlers) GetLimits(ctx context.Context, req *threshv1.GetLimitsRequest) (*threshv1.GetLimitsResponse, error) {
	_, global, err := h.Usage.Counter(ctx, capacity.Key{Scope: capacity.ScopeGlobal})
	if err != nil {
		return nil, fail(err, "")
	}
	out := &threshv1.GetLimitsResponse{Limits: []*threshv1.Limit{limit(threshv1.LimitScope_LIMIT_SCOPE_GLOBAL, "", "", global)}}
	if id := req.GetQueueId(); id != "" {
		q, err := h.Config.Queue(ctx, id)
		if err != nil {
			return nil, fail(err, "queue_id")
		}
		out.Limits = append(out.Limits, limit(threshv1.LimitScope_LIMIT_SCOPE_QUEUE, id, "", int(q.Limit)))
	}
	if slug := req.GetPipelineSlug(); slug != "" {
		p, err := h.pipeline(ctx, slug)
		if err != nil {
			return nil, fail(err, "pipeline_slug")
		}
		out.Limits = append(out.Limits, limit(threshv1.LimitScope_LIMIT_SCOPE_PIPELINE, "", slug, int(p.Limit)))
	}
	return out, nil
}

// GetUsage implements CapacityService: each counter's environments, and
// the runnable jobs its scope covers that wait for an environment.
func (h *Handlers) GetUsage(ctx context.Context, req *threshv1.GetUsageRequest) (*threshv1.GetUsageResponse, error) {
	all, err := h.queues(ctx, "")
	if err != nil {
		return nil, fail(err, "")
	}
	ids := func(qs []config.Queue) []string {
		out := make([]string, len(qs))
		for i, q := range qs {
			out[i] = q.ID
		}
		return out
	}
	out := &threshv1.GetUsageResponse{}
	add := func(k capacity.Key, queues []string, l *threshv1.Limit) error {
		u, err := capacity.UsageOf(ctx, h.Usage, k, queues)
		if err != nil {
			return err
		}
		if u.Limit > 0 {
			n := int32(u.Limit)
			l.MaxEnvironments = &n
		}
		out.Usages = append(out.Usages, &threshv1.Usage{Limit: l, InUse: int32(u.InUse), WaitingJobs: int32(u.Waiting)})
		return nil
	}
	if err := add(capacity.Key{Scope: capacity.ScopeGlobal}, ids(all), &threshv1.Limit{Scope: threshv1.LimitScope_LIMIT_SCOPE_GLOBAL}); err != nil {
		return nil, fail(err, "")
	}
	if id := req.GetQueueId(); id != "" {
		if _, err := h.Config.Queue(ctx, id); err != nil {
			return nil, fail(err, "queue_id")
		}
		if err := add(capacity.Key{Scope: capacity.ScopeQueue, ID: id}, []string{id}, &threshv1.Limit{Scope: threshv1.LimitScope_LIMIT_SCOPE_QUEUE, QueueId: id}); err != nil {
			return nil, fail(err, "")
		}
	}
	if slug := req.GetPipelineSlug(); slug != "" {
		p, err := h.pipeline(ctx, slug)
		if err != nil {
			return nil, fail(err, "pipeline_slug")
		}
		cluster := slices.DeleteFunc(slices.Clone(all), func(q config.Queue) bool { return q.ClusterID != p.ClusterID })
		if err := add(capacity.Key{Scope: capacity.ScopePipeline, ID: p.ID}, ids(cluster), &threshv1.Limit{Scope: threshv1.LimitScope_LIMIT_SCOPE_PIPELINE, PipelineSlug: slug}); err != nil {
			return nil, fail(err, "")
		}
	}
	return out, nil
}

// GetSpendingEstimate implements CapacityService.
func (h *Handlers) GetSpendingEstimate(ctx context.Context, _ *threshv1.GetSpendingEstimateRequest) (*threshv1.GetSpendingEstimateResponse, error) {
	st, err := spending.StatusAt(ctx, h.Spending, h.now())
	if err != nil {
		return nil, fail(err, "")
	}
	return &threshv1.GetSpendingEstimateResponse{Estimate: estimate(st)}, nil
}

// estimate is st, with the disclaimer every estimate carries (R18).
func estimate(st spending.Status) *threshv1.SpendingEstimate {
	out := &threshv1.SpendingEstimate{Month: st.Month, EstimateMicros: st.EstimateMicros, Disclaimer: spending.Disclaimer}
	if st.LimitMicros != nil {
		out.LimitMicros = new(*st.LimitMicros)
	}
	for _, r := range st.Reservations {
		out.ReservedMicros += r.EstimateMicros
	}
	return out
}

// write returns the receipt a write commits, or nil for none.
type write func() (idempotency.Write, error)

// each checks every entry, then writes them in order, the last with the
// receipt of resp. An error names the entry it came from.
func (h *Handlers) each(ctx context.Context, entries []entry, resp proto.Message) error {
	for _, e := range entries {
		if err := e.check(); err != nil {
			return fail(err, e.field)
		}
	}
	for i, e := range entries {
		var rcpt write = func() (idempotency.Write, error) { return nil, nil }
		if i == len(entries)-1 {
			rcpt = func() (idempotency.Write, error) { return request.Receipt(ctx, resp) }
		}
		if err := e.do(rcpt); err != nil {
			return fail(err, e.field)
		}
	}
	return nil
}

// global changes the global limits with change, at the version it reads.
// Limits never set are created only when create holds, since a change
// that leaves the environment limit unset is refused.
func (h *Handlers) global(ctx context.Context, change func(*config.GlobalLimits), create bool, w write) error {
	return retry(func() error {
		g, err := h.Config.GlobalLimits(ctx)
		if errors.Is(err, config.ErrNotFound) {
			if !create {
				return rpcerror.New(threshv1.OperatorErrorReason_OPERATOR_ERROR_REASON_GLOBAL_LIMITS_UNSET,
					"the global limits were never set", rpcerror.WithCause(err))
			}
			g, err = config.GlobalLimits{}, nil
		}
		if err != nil {
			return err
		}
		change(&g)
		_, err = h.Config.SetGlobalLimits(ctx, g, func(config.GlobalLimits) (idempotency.Write, error) { return w() })
		return err
	})
}

// queue changes queue id with change, at the version it reads.
func (h *Handlers) queue(ctx context.Context, id string, change func(*config.Queue), w write) error {
	return retry(func() error {
		q, err := h.Config.Queue(ctx, id)
		if err != nil {
			return fmt.Errorf("queue %s: %w", id, err)
		}
		change(&q)
		_, err = h.Config.UpdateQueue(ctx, q, func(config.Queue) (idempotency.Write, error) { return w() })
		return err
	})
}

// updatePipeline changes the pipeline slug names with change, at the
// version it reads.
func (h *Handlers) updatePipeline(ctx context.Context, slug string, change func(*config.Pipeline), w write) error {
	return retry(func() error {
		p, err := h.pipeline(ctx, slug)
		if err != nil {
			return err
		}
		change(&p)
		_, err = h.Config.UpdatePipeline(ctx, p, func(config.Pipeline) (idempotency.Write, error) { return w() })
		return err
	})
}

// retry runs f again while it loses a race to another write, up to
// attempts times.
func retry(f func() error) error {
	var err error
	for range attempts {
		if err = f(); !errors.Is(err, config.ErrStale) {
			return err
		}
	}
	return err
}

// pageOf returns the page of all, in the order of the IDs id gives, that
// starts after the ID after, and the token of the next page, empty on the
// last.
func pageOf[T any](all []T, id func(T) string, after string, size int) ([]T, string) {
	all = slices.SortedFunc(slices.Values(all), func(a, b T) int { return cmp.Compare(id(a), id(b)) })
	start := 0
	if after != "" {
		start = sort.Search(len(all), func(i int) bool { return id(all[i]) > after })
	}
	end := min(start+size, len(all))
	if end == len(all) {
		return all[start:end], ""
	}
	return all[start:end], request.Token(id(all[end-1]))
}

// fail maps a use case's error to the API's. field names what a not-found
// refers to.
func fail(err error, field string) error {
	var (
		verr *config.ValidationError
		refs *config.ReferencedError
	)
	switch {
	case errors.As(err, &verr):
		opts := []rpcerror.Option{rpcerror.WithCause(err)}
		if field != "" {
			opts = append(opts, rpcerror.WithMetadata("field", field))
		}
		for i, p := range verr.Problems {
			opts = append(opts, rpcerror.WithMetadata("problems."+strconv.Itoa(i), p))
		}
		return rpcerror.New(threshv1.OperatorErrorReason_OPERATOR_ERROR_REASON_CONFIG_INVALID, verr.Error(), opts...)
	case errors.Is(err, config.ErrNotFound), errors.Is(err, agent.ErrNotFound):
		return rpcerror.New(surfacev1.CommonReason_COMMON_REASON_NOT_FOUND, err.Error(),
			rpcerror.WithMetadata("field", field), rpcerror.WithCause(err))
	case errors.Is(err, config.ErrExists):
		return rpcerror.New(threshv1.OperatorErrorReason_OPERATOR_ERROR_REASON_NAME_TAKEN, err.Error(), rpcerror.WithCause(err))
	case errors.As(err, &refs):
		opts := []rpcerror.Option{rpcerror.WithCause(err)}
		if field != "" {
			opts = append(opts, rpcerror.WithMetadata("field", field))
		}
		for i, r := range refs.References {
			opts = append(opts, rpcerror.WithMetadata("references."+strconv.Itoa(i), r))
		}
		return rpcerror.New(threshv1.OperatorErrorReason_OPERATOR_ERROR_REASON_STILL_REFERENCED, err.Error(), opts...)
	case errors.Is(err, config.ErrStale), errors.Is(err, agent.ErrStale):
		return rpcerror.New(surfacev1.CommonReason_COMMON_REASON_REVISION_CONFLICT, "another write kept changing it; send the request again", rpcerror.WithCause(err))
	}
	return rpcerror.From(err)
}

// deleted is the receipt callback of a delete, which answers response.
func deleted[R proto.Message](ctx context.Context, resp *R, response R) func(struct{}) (idempotency.Write, error) {
	return func(struct{}) (idempotency.Write, error) {
		*resp = response
		return request.Receipt(ctx, response)
	}
}

// DeleteCluster implements OperatorService.
func (h *Handlers) DeleteCluster(ctx context.Context, req *threshv1.DeleteClusterRequest) (*threshv1.DeleteClusterResponse, error) {
	var resp *threshv1.DeleteClusterResponse
	err := retry(func() error {
		return h.Config.DeleteCluster(ctx, req.GetClusterId(), deleted(ctx, &resp, &threshv1.DeleteClusterResponse{}))
	})
	if err != nil {
		return nil, fail(err, "cluster_id")
	}
	return resp, nil
}

// DeleteQueue implements OperatorService.
func (h *Handlers) DeleteQueue(ctx context.Context, req *threshv1.DeleteQueueRequest) (*threshv1.DeleteQueueResponse, error) {
	var resp *threshv1.DeleteQueueResponse
	err := retry(func() error {
		return h.Config.DeleteQueue(ctx, req.GetQueueId(), deleted(ctx, &resp, &threshv1.DeleteQueueResponse{}))
	})
	if err != nil {
		return nil, fail(err, "queue_id")
	}
	return resp, nil
}

// DeletePipeline implements OperatorService.
func (h *Handlers) DeletePipeline(ctx context.Context, req *threshv1.DeletePipelineRequest) (*threshv1.DeletePipelineResponse, error) {
	var resp *threshv1.DeletePipelineResponse
	err := retry(func() error {
		p, err := h.pipeline(ctx, req.GetSlug())
		if err != nil {
			return err
		}
		return h.Config.DeletePipeline(ctx, p.ID, deleted(ctx, &resp, &threshv1.DeletePipelineResponse{}))
	})
	if err != nil {
		return nil, fail(err, "slug")
	}
	return resp, nil
}
