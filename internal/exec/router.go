package exec

import (
	"context"
	"fmt"
)

// Router is a Backend over several, which provisions each environment on
// the backend its template names (Template.Backend), and the default one
// when it names none. Terminate and Describe know only an environment's
// ID, so Locate names the backend that runs it, from the control plane's
// own records: asking the backends instead would make one that can't be
// reached hold up every environment's teardown.
type Router struct {
	// Default runs templates that name no backend.
	Default Backend
	// Named are the other backends, by the name a template gives.
	Named map[string]Backend
	// Locate returns the name of the backend that runs environment envID,
	// the one its queue's template names, or "" for the default.
	Locate func(ctx context.Context, envID string) (string, error)
}

var _ Backend = Router{}

// Provision implements Backend on the backend spec's template names. A
// name no backend answers to is refused for good, as a template this
// deployment can never run.
func (r Router) Provision(ctx context.Context, spec EnvSpec) (Handle, error) {
	name := spec.Template.Backend
	if name == "" {
		return r.Default.Provision(ctx, spec)
	}
	b, ok := r.Named[name]
	if !ok {
		return Handle{}, &CapacityError{Reason: fmt.Sprintf("exec: no backend named %q in this deployment", name)}
	}
	return b.Provision(ctx, spec)
}

// runner is the backend that runs envID. An environment whose template
// names a backend the deployment doesn't run never ran on any, so the
// default answers for it: it knows no such environment.
func (r Router) runner(ctx context.Context, envID string) (Backend, error) {
	name, err := r.Locate(ctx, envID)
	if err != nil {
		return nil, err
	}
	if b, ok := r.Named[name]; ok {
		return b, nil
	}
	return r.Default, nil
}

// Terminate implements Backend on the backend that runs envID.
func (r Router) Terminate(ctx context.Context, envID string) error {
	b, err := r.runner(ctx, envID)
	if err != nil {
		return err
	}
	return b.Terminate(ctx, envID)
}

// Describe implements Backend on the backend that runs envID.
func (r Router) Describe(ctx context.Context, envID string) (Handle, error) {
	b, err := r.runner(ctx, envID)
	if err != nil {
		return Handle{}, err
	}
	return b.Describe(ctx, envID)
}

// Limits implements Backend with the default backend's hint, which the
// named backends' own Provision refusals bound in turn.
func (r Router) Limits() Limits { return r.Default.Limits() }
