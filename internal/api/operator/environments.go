package operator

import (
	"context"
	"sort"

	"github.com/steading-ai/workshop/idempotency"

	threshv1 "github.com/steading-ai/thresh/gen/thresh/v1"
	"github.com/steading-ai/thresh/internal/api/request"
	"github.com/steading-ai/thresh/internal/domain/agent"
)

// GetEnvironment implements OperatorService.
func (h *Handlers) GetEnvironment(ctx context.Context, req *threshv1.GetEnvironmentRequest) (*threshv1.GetEnvironmentResponse, error) {
	e, err := h.Envs.Environment(ctx, req.GetEnvironmentId())
	if err != nil {
		return nil, fail(err, "environment_id")
	}
	return &threshv1.GetEnvironmentResponse{Environment: Environment(e)}, nil
}

// ListEnvironments implements OperatorService. It lists the environments
// that haven't ended, whatever live says: no index lists the ones that
// have, which GetEnvironment reads.
func (h *Handlers) ListEnvironments(ctx context.Context, req *threshv1.ListEnvironmentsRequest) (*threshv1.ListEnvironmentsResponse, error) {
	size, after, err := request.Paging(req.GetPageSize(), req.GetPageToken())
	if err != nil {
		return nil, err
	}
	all, err := h.Envs.Live(ctx, req.GetQueueId())
	if err != nil {
		return nil, fail(err, "")
	}
	// all is newest first, which is ID order, descending.
	start := 0
	if after != "" {
		start = sort.Search(len(all), func(i int) bool { return all[i].ID < after })
	}
	end := min(start+size, len(all))
	out := &threshv1.ListEnvironmentsResponse{}
	for _, e := range all[start:end] {
		out.Environments = append(out.Environments, Environment(e))
	}
	if end < len(all) {
		out.NextPageToken = request.Token(all[end-1].ID)
	}
	return out, nil
}

// TerminateEnvironment implements OperatorService.
func (h *Handlers) TerminateEnvironment(ctx context.Context, req *threshv1.TerminateEnvironmentRequest) (*threshv1.TerminateEnvironmentResponse, error) {
	var resp *threshv1.TerminateEnvironmentResponse
	_, err := h.Envs.Terminate(ctx, req.GetEnvironmentId(), func(e agent.Env) (idempotency.Write, error) {
		resp = &threshv1.TerminateEnvironmentResponse{Environment: Environment(e)}
		return request.Receipt(ctx, resp)
	})
	if err != nil {
		return nil, fail(err, "environment_id")
	}
	return resp, nil
}
