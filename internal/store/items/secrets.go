package items

import (
	"context"
	"errors"
	"fmt"

	"github.com/steading-ai/thresh/internal/domain/secret"
	"github.com/steading-ai/thresh/internal/store"
)

// Secrets implements secret.Jobs on the table.
type Secrets struct {
	Table *store.Table
}

var _ secret.Jobs = Secrets{}

// Job implements secret.Jobs.
func (s Secrets) Job(ctx context.Context, id string) (secret.Job, error) {
	it, err := s.Table.Get(ctx, JobKey(id), true)
	if errors.Is(err, store.ErrNotFound) {
		return secret.Job{}, fmt.Errorf("items: job %s: %w", id, secret.ErrNotFound)
	}
	if err != nil {
		return secret.Job{}, err
	}
	j, err := Decode[Job](it)
	if err != nil {
		return secret.Job{}, err
	}
	return secret.Job{ID: j.ID, PipelineID: j.PipelineID, ClusterID: j.ClusterID}, nil
}
