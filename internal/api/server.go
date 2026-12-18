package api

import (
	"context"

	"connectrpc.com/connect/v2"
	"github.com/steading-ai/workshop/idempotency"
	"github.com/steading-ai/workshop/log"
	"github.com/steading-ai/workshop/log/rpclog"

	"github.com/steading-ai/thresh/gen/thresh/v1/threshv1connect"
	"github.com/steading-ai/thresh/internal/api/builds"
	"github.com/steading-ai/thresh/internal/api/observe"
	"github.com/steading-ai/thresh/internal/api/operator"
	"github.com/steading-ai/thresh/internal/creds/apitoken"
	domainobserve "github.com/steading-ai/thresh/internal/domain/observe"
)

// Options are what the native API's server is built from.
type Options struct {
	Tokens *apitoken.Service
	// Receipts keeps the idempotency receipts of calls with a request_id.
	Receipts idempotency.Store
	// HashKeys are the keys a receipt's request hash is taken under, the
	// current first (idempotency.WithHashKey); with none it is unkeyed.
	HashKeys [][]byte
	// Logger receives the access log; Workshop's default when nil.
	Logger *log.Logger
	// Observe serves LogService, EventService and ArtifactService;
	// they answer unimplemented when it is nil.
	Observe *observe.Handlers
	// Builds serves BuildService and JobService; they answer
	// unimplemented when it is nil.
	Builds *builds.Handlers
	// Operator serves OperatorService and CapacityService. When it is
	// nil, OperatorService serves only the token procedures and
	// CapacityService answers unimplemented.
	Operator *operator.Handlers
}

// Viewer is what the token of ctx's call may read: the pipelines it is
// restricted to, or all of them; nothing for a call with no token.
func Viewer(ctx context.Context) domainobserve.Viewer {
	t, ok := PrincipalOf(ctx)
	if !ok {
		return domainobserve.Viewer{Nobody: true}
	}
	return domainobserve.Viewer{Pipelines: t.Pipelines}
}

// NewServer returns the native API's server: every service of
// thresh.v1, behind the access log, panic recovery, Authenticate and the
// idempotency interceptor, in that order, so every call is authenticated
// before anything else reads state, and a request_id is scoped to the
// token that sent it and its request hashed under HashKeys. A procedure
// without a handler answers unimplemented, once its caller is
// authenticated and in scope.
func NewServer(o Options) *connect.Server {
	var access []rpclog.Option
	if o.Logger != nil {
		access = append(access, rpclog.WithLogger(o.Logger))
	}
	var hashing []idempotency.Option
	if len(o.HashKeys) > 0 {
		hashing = append(hashing, idempotency.WithHashKey(o.HashKeys[0], o.HashKeys[1:]...))
	}
	srv := connect.NewServer(
		rpclog.Access(access...),
		rpclog.Recover(access...),
		Authenticate(o.Tokens),
		idempotency.Interceptor(o.Receipts, Principal, hashing...),
	)
	if h := o.Builds; h != nil {
		if h.Viewer == nil {
			h.Viewer = Viewer
		}
		if h.Actor == nil {
			h.Actor = Principal
		}
		threshv1connect.RegisterBuildServiceHandler(srv, h)
		threshv1connect.RegisterJobServiceHandler(srv, h)
	} else {
		threshv1connect.RegisterBuildServiceHandler(srv, threshv1connect.UnimplementedBuildServiceHandler{})
		threshv1connect.RegisterJobServiceHandler(srv, threshv1connect.UnimplementedJobServiceHandler{})
	}
	if h := o.Observe; h != nil {
		if h.Viewer == nil {
			h.Viewer = Viewer
		}
		threshv1connect.RegisterLogServiceHandler(srv, h)
		threshv1connect.RegisterEventServiceHandler(srv, h)
		threshv1connect.RegisterArtifactServiceHandler(srv, h)
		threshv1connect.RegisterReportServiceHandler(srv, observe.Reports{Handlers: h})
	} else {
		threshv1connect.RegisterLogServiceHandler(srv, threshv1connect.UnimplementedLogServiceHandler{})
		threshv1connect.RegisterEventServiceHandler(srv, threshv1connect.UnimplementedEventServiceHandler{})
		threshv1connect.RegisterArtifactServiceHandler(srv, threshv1connect.UnimplementedArtifactServiceHandler{})
		threshv1connect.RegisterReportServiceHandler(srv, threshv1connect.UnimplementedReportServiceHandler{})
	}
	if h := o.Operator; h != nil {
		if h.Viewer == nil {
			h.Viewer = Viewer
		}
		if h.Tokens == nil {
			h.Tokens = &Operator{Tokens: o.Tokens}
		}
		threshv1connect.RegisterCapacityServiceHandler(srv, h)
		threshv1connect.RegisterOperatorServiceHandler(srv, h)
	} else {
		threshv1connect.RegisterCapacityServiceHandler(srv, threshv1connect.UnimplementedCapacityServiceHandler{})
		threshv1connect.RegisterOperatorServiceHandler(srv, &Operator{Tokens: o.Tokens})
	}
	return srv
}
