package operator

import (
	"context"
	"errors"

	surfacev1 "github.com/steading-ai/workshop/gen/steading/surface/v1"
	"github.com/steading-ai/workshop/idempotency"
	"github.com/steading-ai/workshop/rpcerror"

	threshv1 "github.com/steading-ai/thresh/gen/thresh/v1"
	"github.com/steading-ai/thresh/internal/api/request"
	"github.com/steading-ai/thresh/internal/domain/secret"
)

// owner is what a secret belongs to, as a request names it and the
// domain keeps it.
type owner struct {
	clusterID, slug string
	scope           secret.Scope
}

// unused refuses a secret that sets pipeline_slugs, which the API keeps
// but doesn't use.
func unused(s *threshv1.Secret) error {
	if len(s.GetPipelineSlugs()) > 0 { //nolint:staticcheck // read only to refuse it
		return request.Invalid("secret.pipeline_slugs", "pipeline_slugs isn't used: name a pipeline's secret by pipeline_slug")
	}
	return nil
}

// owned reads the cluster or pipeline a request names; exactly one of
// clusterID and slug is set, and it must exist.
func (h *Handlers) owned(ctx context.Context, clusterID, slug string) (owner, error) {
	switch {
	case (clusterID == "") == (slug == ""):
		return owner{}, request.Invalid("cluster_id", "set exactly one of cluster_id and pipeline_slug")
	case clusterID != "":
		if _, err := h.Config.Cluster(ctx, clusterID); err != nil {
			return owner{}, fail(err, "cluster_id")
		}
		return owner{clusterID: clusterID, scope: secret.Scope{Kind: secret.Cluster, ID: clusterID}}, nil
	}
	p, err := h.pipeline(ctx, slug)
	if err != nil {
		return owner{}, fail(err, "pipeline_slug")
	}
	return owner{slug: slug, scope: secret.Scope{Kind: secret.Pipeline, ID: p.ID}}, nil
}

// Secret is i, a secret of o, as the API answers it: never its value.
func Secret(o owner, i secret.Info) *threshv1.Secret {
	return &threshv1.Secret{ClusterId: o.clusterID, PipelineSlug: o.slug, Key: i.Key, CreatedAt: stamp(i.CreatedAt), UpdatedAt: stamp(i.UpdatedAt)}
}

// GetSecret implements OperatorService.
func (h *Handlers) GetSecret(ctx context.Context, req *threshv1.GetSecretRequest) (*threshv1.GetSecretResponse, error) {
	o, err := h.owned(ctx, req.GetClusterId(), req.GetPipelineSlug())
	if err != nil {
		return nil, err
	}
	i, err := h.Secrets.Get(ctx, o.scope, req.GetKey())
	if err != nil {
		return nil, secretFail(err)
	}
	return &threshv1.GetSecretResponse{Secret: Secret(o, i)}, nil
}

// ListSecrets implements OperatorService.
func (h *Handlers) ListSecrets(ctx context.Context, req *threshv1.ListSecretsRequest) (*threshv1.ListSecretsResponse, error) {
	size, after, err := request.Paging(req.GetPageSize(), req.GetPageToken())
	if err != nil {
		return nil, err
	}
	o, err := h.owned(ctx, req.GetClusterId(), req.GetPipelineSlug())
	if err != nil {
		return nil, err
	}
	all, err := h.Secrets.List(ctx, o.scope)
	if err != nil {
		return nil, secretFail(err)
	}
	page, next := pageOf(all, func(i secret.Info) string { return i.Key }, after, size)
	out := &threshv1.ListSecretsResponse{NextPageToken: next}
	for _, i := range page {
		out.Secrets = append(out.Secrets, Secret(o, i))
	}
	return out, nil
}

// CreateSecret implements OperatorService. Its receipt holds the response,
// which never holds the value.
func (h *Handlers) CreateSecret(ctx context.Context, req *threshv1.CreateSecretRequest) (*threshv1.CreateSecretResponse, error) {
	s := req.GetSecret()
	if err := unused(s); err != nil {
		return nil, err
	}
	o, err := h.owned(ctx, s.GetClusterId(), s.GetPipelineSlug())
	if err != nil {
		return nil, err
	}
	var resp *threshv1.CreateSecretResponse
	_, err = h.Secrets.Create(ctx, o.scope, s.GetKey(), req.GetValue(), func(i secret.Info) (idempotency.Write, error) {
		resp = &threshv1.CreateSecretResponse{Secret: Secret(o, i)}
		return request.Receipt(ctx, resp)
	})
	if err != nil {
		return nil, secretFail(err)
	}
	return resp, nil
}

// UpdateSecret implements OperatorService. Its receipt holds the response,
// which never holds the value.
func (h *Handlers) UpdateSecret(ctx context.Context, req *threshv1.UpdateSecretRequest) (*threshv1.UpdateSecretResponse, error) {
	s := req.GetSecret()
	if err := unused(s); err != nil {
		return nil, err
	}
	switch {
	case len(req.GetUpdateMask().GetPaths()) > 0: //nolint:staticcheck // read only to refuse it
		return nil, request.Invalid("update_mask", "update_mask isn't used: an update changes only the value")
	case req.Value == nil:
		return nil, request.Invalid("value", "value is required")
	}
	o, err := h.owned(ctx, s.GetClusterId(), s.GetPipelineSlug())
	if err != nil {
		return nil, err
	}
	var resp *threshv1.UpdateSecretResponse
	_, err = h.Secrets.Update(ctx, o.scope, s.GetKey(), req.GetValue(), func(i secret.Info) (idempotency.Write, error) {
		resp = &threshv1.UpdateSecretResponse{Secret: Secret(o, i)}
		return request.Receipt(ctx, resp)
	})
	if err != nil {
		return nil, secretFail(err)
	}
	return resp, nil
}

// DeleteSecret implements OperatorService.
func (h *Handlers) DeleteSecret(ctx context.Context, req *threshv1.DeleteSecretRequest) (*threshv1.DeleteSecretResponse, error) {
	o, err := h.owned(ctx, req.GetClusterId(), req.GetPipelineSlug())
	if err != nil {
		return nil, err
	}
	resp := &threshv1.DeleteSecretResponse{}
	err = h.Secrets.Delete(ctx, o.scope, req.GetKey(), func() (idempotency.Write, error) { return request.Receipt(ctx, resp) })
	if err != nil {
		return nil, secretFail(err)
	}
	return resp, nil
}

// secretFail maps a secret use case's error to the API's. The domain's
// messages name a key and a limit, never a value.
func secretFail(err error) error {
	switch {
	case errors.Is(err, secret.ErrInvalid):
		return rpcerror.New(surfacev1.CommonReason_COMMON_REASON_INVALID_ARGUMENT, err.Error(), rpcerror.WithMetadata("field", "secret"))
	case errors.Is(err, secret.ErrNotFound):
		return rpcerror.New(surfacev1.CommonReason_COMMON_REASON_NOT_FOUND, "no such secret", rpcerror.WithMetadata("field", "key"))
	case errors.Is(err, secret.ErrExists):
		return rpcerror.New(threshv1.OperatorErrorReason_OPERATOR_ERROR_REASON_NAME_TAKEN, "the key has a secret already", rpcerror.WithMetadata("field", "key"))
	}
	return rpcerror.From(err)
}
