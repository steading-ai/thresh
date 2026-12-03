package local

import (
	"context"
	"errors"
	"fmt"

	"github.com/moby/moby/client"
)

// Reap removes this deployment's containers whose environment the
// terminal function reports as terminal, and returns their environment IDs. The reconciler
// calls it, so a container whose Terminate was lost is removed anyway (R1).
// A container terminal can't judge is left, and its error returned.
func (b *Backend) Reap(ctx context.Context, terminal func(ctx context.Context, envID string) (bool, error)) ([]string, error) {
	res, err := b.cli.ContainerList(ctx, client.ContainerListOptions{
		All:     true,
		Filters: make(client.Filters).Add("label", LabelRunID+"="+b.cfg.RunID),
	})
	if err != nil {
		return nil, fmt.Errorf("local: list environments: %w", err)
	}
	var reaped []string
	var errs []error
	for _, c := range res.Items {
		id := c.Labels[LabelEnvID]
		if id == "" {
			continue
		}
		done, err := terminal(ctx, id)
		if err != nil {
			errs = append(errs, fmt.Errorf("local: is environment %s terminal: %w", id, err))
			continue
		}
		if !done {
			continue
		}
		if err := b.Terminate(ctx, id); err != nil {
			errs = append(errs, err)
			continue
		}
		b.log.Info("reaped environment", "env_id", id, "container", c.ID)
		reaped = append(reaped, id)
	}
	return reaped, errors.Join(errs...)
}
