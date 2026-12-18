package items

import (
	"context"
	"errors"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	"github.com/steading-ai/workshop/idempotency"

	"github.com/steading-ai/thresh/internal/domain/schedule"
	"github.com/steading-ai/thresh/internal/store"
)

// ScheduleRecord is one of a pipeline's schedules,
// `SCHEDULE#<pipelineID>` / `ID#<scheduleID>`.
type ScheduleRecord struct {
	ID         string            `dynamodbav:"id"`
	PipelineID string            `dynamodbav:"pipeline_id"`
	Label      string            `dynamodbav:"label"`
	Cronline   string            `dynamodbav:"cronline"`
	Branch     string            `dynamodbav:"branch,omitempty"`
	Commit     string            `dynamodbav:"commit,omitempty"`
	Message    string            `dynamodbav:"message,omitempty"`
	Env        map[string]string `dynamodbav:"env,omitempty"`
	Enabled    bool              `dynamodbav:"enabled"`
	Epoch      int64             `dynamodbav:"epoch"`
	CreatedAt  string            `dynamodbav:"created_at"`
	UpdatedAt  string            `dynamodbav:"updated_at"`
}

// SchedulePartition is the partition of a pipeline's schedules.
func SchedulePartition(pipelineID string) string { return "SCHEDULE#" + pipelineID }

// ScheduleKey is the key of one of a pipeline's schedules.
func ScheduleKey(pipelineID, id string) store.Key {
	return store.Key{PK: SchedulePartition(pipelineID), SK: "ID#" + id}
}

// Key implements Keyed.
func (r ScheduleRecord) Key() store.Key { return ScheduleKey(r.PipelineID, r.ID) }

func scheduleRecord(s schedule.Schedule) ScheduleRecord {
	return ScheduleRecord{
		ID: s.ID, PipelineID: s.PipelineID, Label: s.Label, Cronline: s.Cronline, Branch: s.Branch, Commit: s.Commit,
		Message: s.Message, Env: s.Env, Enabled: s.Enabled, Epoch: s.Epoch, CreatedAt: Time(s.CreatedAt), UpdatedAt: Time(s.UpdatedAt),
	}
}

func (r ScheduleRecord) schedule() (schedule.Schedule, error) {
	created, err := parseTime(r.CreatedAt)
	if err != nil {
		return schedule.Schedule{}, err
	}
	updated, err := parseTime(r.UpdatedAt)
	if err != nil {
		return schedule.Schedule{}, err
	}
	return schedule.Schedule{
		ID: r.ID, PipelineID: r.PipelineID, Label: r.Label, Cronline: r.Cronline, Branch: r.Branch, Commit: r.Commit,
		Message: r.Message, Env: r.Env, Enabled: r.Enabled, Epoch: r.Epoch, CreatedAt: created, UpdatedAt: updated,
	}, nil
}

// Schedules keeps pipelines' schedules: schedule.Store.
type Schedules struct {
	Table *store.Table
}

var _ schedule.Store = Schedules{}

// Schedules implements schedule.Store.
func (s Schedules) Schedules(ctx context.Context, pipelineID string) ([]schedule.Schedule, error) {
	its, err := s.Table.Range(ctx, SchedulePartition(pipelineID), "ID#")
	if err != nil {
		return nil, err
	}
	out := make([]schedule.Schedule, 0, len(its))
	for _, it := range its {
		r, err := Decode[ScheduleRecord](it)
		if err != nil {
			return nil, err
		}
		sc, err := r.schedule()
		if err != nil {
			return nil, err
		}
		out = append(out, sc)
	}
	return out, nil
}

// Schedule implements schedule.Store, reading strongly.
func (s Schedules) Schedule(ctx context.Context, pipelineID, id string) (schedule.Schedule, error) {
	it, err := s.Table.Get(ctx, ScheduleKey(pipelineID, id), true)
	if errors.Is(err, store.ErrNotFound) {
		return schedule.Schedule{}, fmt.Errorf("items: schedule %s: %w", id, schedule.ErrNotFound)
	}
	if err != nil {
		return schedule.Schedule{}, err
	}
	r, err := Decode[ScheduleRecord](it)
	if err != nil {
		return schedule.Schedule{}, err
	}
	return r.schedule()
}

// Put implements schedule.Store.
func (s Schedules) Put(ctx context.Context, sc schedule.Schedule, prev int64, receipt idempotency.Write) error {
	it, err := Encode(scheduleRecord(sc))
	if err != nil {
		return err
	}
	cond := expression.AttributeNotExists(expression.Name("pk"))
	if prev != 0 {
		cond = expression.Name("epoch").Equal(expression.Value(prev))
	}
	err = s.Table.Write(ctx, new(store.Tx).Put(it, cond).Receipt(receipt))
	if err == nil {
		return nil
	}
	i, current := cancelled(err)
	switch {
	case conflicted(err):
		// Another write touched it: the caller rereads.
		return fmt.Errorf("items: schedule %s: %w: %w", sc.ID, schedule.ErrStale, err)
	case i != 0:
		return err
	case prev != 0 && current == nil:
		// The schedule an update read is gone.
		return fmt.Errorf("items: schedule %s: %w", sc.ID, schedule.ErrNotFound)
	}
	return fmt.Errorf("items: schedule %s: %w", sc.ID, schedule.ErrStale)
}

// Delete implements schedule.Store.
func (s Schedules) Delete(ctx context.Context, pipelineID, id string, receipt idempotency.Write) error {
	err := s.Table.Write(ctx, new(store.Tx).
		Delete(ScheduleKey(pipelineID, id), expression.AttributeExists(expression.Name("pk"))).
		Receipt(receipt))
	if i, _ := cancelled(err); i == 0 {
		return fmt.Errorf("items: schedule %s: %w", id, schedule.ErrNotFound)
	}
	return err
}

// PipelineScheduleIDs lists a pipeline's schedules' IDs, for its delete:
// config.Schedules.
func (s Schedules) PipelineScheduleIDs(ctx context.Context, pipelineID string) ([]string, error) {
	all, err := s.Schedules(ctx, pipelineID)
	if err != nil {
		return nil, err
	}
	ids := make([]string, len(all))
	for i, sc := range all {
		ids[i] = sc.ID
	}
	return ids, nil
}
