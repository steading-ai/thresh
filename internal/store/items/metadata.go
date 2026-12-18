package items

import (
	"context"
	"errors"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"

	"github.com/steading-ai/thresh/internal/domain/metadata"
	"github.com/steading-ai/thresh/internal/store"
)

// metaDataPrefix starts the sort key of a build's meta-data entries.
const metaDataPrefix = "META#"

// MetaDataStore implements metadata.Store on the table: each entry is a
// MetaData item under its build's partition.
type MetaDataStore struct {
	Table *store.Table
}

var _ metadata.Store = MetaDataStore{}

// metaGet reads the item at key into a T, strongly consistent, wrapping
// metadata.ErrNotFound when there is none.
func metaGet[T any](ctx context.Context, t *store.Table, key store.Key) (T, error) {
	var zero T
	it, err := t.Get(ctx, key, true)
	if errors.Is(err, store.ErrNotFound) {
		return zero, fmt.Errorf("items: %s: %w", key, metadata.ErrNotFound)
	}
	if err != nil {
		return zero, err
	}
	return Decode[T](it)
}

// Job implements metadata.Store.
func (s MetaDataStore) Job(ctx context.Context, id string) (metadata.Job, error) {
	j, err := metaGet[Job](ctx, s.Table, JobKey(id))
	return metadata.Job{ID: j.ID, BuildID: j.BuildID, EnvID: j.EnvID}, err
}

// ParentBuild implements metadata.Store.
func (s MetaDataStore) ParentBuild(ctx context.Context, buildID string) (string, error) {
	b, err := metaGet[Build](ctx, s.Table, BuildKey(buildID))
	return b.TriggeredFromBuild, err
}

// EnvJob implements metadata.Store.
func (s MetaDataStore) EnvJob(ctx context.Context, envID string) (string, error) {
	e, err := metaGet[Environment](ctx, s.Table, EnvironmentKey(envID))
	if err != nil {
		return "", err
	}
	if e.JobID == "" {
		return "", fmt.Errorf("items: environment %s holds no job: %w", envID, metadata.ErrNotFound)
	}
	return e.JobID, nil
}

// Set implements metadata.Store, putting every entry in one transaction.
// The caller keeps a batch within one transaction's limits
// (metadata.MaxBatch, metadata.MaxBatchBytes).
func (s MetaDataStore) Set(ctx context.Context, buildID string, es []metadata.Entry) error {
	tx := new(store.Tx)
	for _, e := range es {
		it, err := Encode(MetaData{BuildID: buildID, Name: e.Key, Value: e.Value})
		if err != nil {
			return err
		}
		tx.Put(it, expression.ConditionBuilder{})
	}
	return s.Table.Write(ctx, tx)
}

// Get implements metadata.Store.
func (s MetaDataStore) Get(ctx context.Context, buildID, key string) (string, error) {
	m, err := metaGet[MetaData](ctx, s.Table, MetaDataKey(buildID, key))
	return m.Value, err
}

// Keys implements metadata.Store.
func (s MetaDataStore) Keys(ctx context.Context, buildID string) ([]string, error) {
	its, err := s.Table.Range(ctx, BuildKey(buildID).PK, metaDataPrefix)
	if err != nil {
		return nil, err
	}
	keys := make([]string, 0, len(its))
	for _, it := range its {
		m, err := Decode[MetaData](it)
		if err != nil {
			return nil, err
		}
		keys = append(keys, m.Name)
	}
	return keys, nil
}
