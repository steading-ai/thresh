package items

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/steading-ai/thresh/internal/domain/concurrency"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/pipeline"
	"github.com/steading-ai/thresh/internal/store"
)

// limitedIndex queues each concurrency group's members
// (docs/data-model.md, "Indexes").
const limitedIndex = "limited"

// ConcurrencyGroup is a concurrency group's slots: `CONCURRENCY#<group>`
// / `COUNTER`, holding the IDs of the jobs that hold one. A set, rather
// than a count, makes a release idempotent, so a stream record delivered
// twice releases its job's slot once.
type ConcurrencyGroup struct {
	Holders []string `dynamodbav:"holders,stringset,omitempty"`
}

// ConcurrencyGroupKey is the key of group's item.
func ConcurrencyGroupKey(group string) store.Key {
	return store.Key{PK: "CONCURRENCY#" + group, SK: "COUNTER"}
}

// LimitedPartition is the limited index's partition of group's members.
func LimitedPartition(group string) string { return "LIMITED#" + group }

// Grouped reports whether st puts its jobs in a concurrency group: a
// positive limit and a group, as Buildkite's validation requires of both.
func Grouped(st *pipeline.Step) bool {
	c := st.Concurrency
	return c != nil && c.Group != "" && c.Limit != nil && *c.Limit > 0
}

// SetGroup gives j its step's concurrency group and queues it there, when
// the step has one.
func (j *Job) SetGroup(st *pipeline.Step) {
	if !Grouped(st) {
		return
	}
	c := st.Concurrency
	j.ConcurrencyGroup, j.ConcurrencyLimit, j.ConcurrencyMethod = c.Group, *c.Limit, c.Method
	j.SetQueued()
}

// SetQueued puts j in its group's queue, by scheduled_at, upload order and
// job ID.
func (j *Job) SetQueued() {
	if j.ConcurrencyGroup == "" {
		return
	}
	j.LimitedPK = LimitedPartition(j.ConcurrencyGroup)
	j.LimitedSK = j.ScheduledAt + "#" + N10(j.UploadOrder) + "#" + j.ID
}

// Concurrency implements concurrency.Store on the table.
type Concurrency struct {
	Table *store.Table
	// Now is the clock; time.Now when nil.
	Now func() time.Time
}

var _ concurrency.Store = Concurrency{}

func (s Concurrency) now() time.Time {
	if s.Now == nil {
		return time.Now()
	}
	return s.Now()
}

// Group implements concurrency.Store. The index says which jobs are
// queued, and their items, read strongly consistent in batches, their
// states and versions: an offer decided from an index entry's lagging state would
// leave a job that just became ready unoffered. A member the index still
// lists after it took a slot or ended is left out.
func (s Concurrency) Group(ctx context.Context, name string) (concurrency.Group, error) {
	g := concurrency.Group{Name: name}
	it, err := s.Table.Get(ctx, ConcurrencyGroupKey(name), true)
	switch {
	case errors.Is(err, store.ErrNotFound):
	case err != nil:
		return g, err
	default:
		ci, err := Decode[ConcurrencyGroup](it)
		if err != nil {
			return g, err
		}
		g.Holders, err = s.live(ctx, name, ci.Holders)
		if err != nil {
			return g, err
		}
	}
	its, err := s.Table.IndexAll(ctx, limitedIndex, "limited_pk", LimitedPartition(name))
	if err != nil {
		return g, err
	}
	keys := make([]store.Key, 0, len(its))
	for _, it := range its {
		listed, err := Decode[Job](it)
		if err != nil {
			return g, err
		}
		keys = append(keys, JobKey(listed.ID))
	}
	current, err := s.Table.GetMany(ctx, keys, true)
	if err != nil {
		return g, err
	}
	for _, it := range current {
		j, err := Decode[Job](it)
		if err != nil {
			return g, err
		}
		if j.LimitedPK == "" || state.Job.Terminal(j.State) || slices.Contains(g.Holders, j.ID) {
			continue
		}
		g.Members = append(g.Members, concurrency.Member{
			JobID: j.ID, State: j.State, Version: j.Version, Limit: j.ConcurrencyLimit, Method: j.ConcurrencyMethod,
			Priority: int(j.Priority), ScheduledAt: j.ScheduledAt, UploadOrder: j.UploadOrder,
		})
	}
	return g, nil
}

// live returns the holders whose jobs haven't ended, releasing each one
// that has, or no longer exists: a holder the stream's release never
// reached would otherwise hold its slot for good.
func (s Concurrency) live(ctx context.Context, group string, holders []string) ([]string, error) {
	keys := make([]store.Key, len(holders))
	for i, id := range holders {
		keys[i] = JobKey(id)
	}
	its, err := s.Table.GetMany(ctx, keys, true)
	if err != nil {
		return nil, err
	}
	running := map[string]bool{}
	for _, it := range its {
		j, err := Decode[Job](it)
		if err != nil {
			return nil, err
		}
		running[j.ID] = !state.Job.Terminal(j.State)
	}
	out := make([]string, 0, len(holders))
	for _, id := range holders {
		if running[id] {
			out = append(out, id)
			continue
		}
		if err := s.Release(ctx, group, id); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// groupsPartition lists every concurrency group in the by_parent index,
// by name, so the reconciler can visit each.
const groupsPartition = "CONCURRENCY"

// Groups implements concurrency.Store, from the by_parent index.
func (s Concurrency) Groups(ctx context.Context, after string, limit int) ([]string, string, error) {
	var start store.Item
	if after != "" {
		k := ConcurrencyGroupKey(after)
		start = store.Item{
			"pk": &types.AttributeValueMemberS{Value: k.PK}, "sk": &types.AttributeValueMemberS{Value: k.SK},
			parentPK: &types.AttributeValueMemberS{Value: groupsPartition}, parentSK: &types.AttributeValueMemberS{Value: after},
		}
	}
	its, last, err := s.Table.IndexPage(ctx, byParent, parentPK, groupsPartition, int32(limit), false, start)
	if err != nil {
		return nil, "", err
	}
	names := make([]string, 0, len(its))
	for _, it := range its {
		v, ok := it[parentSK].(*types.AttributeValueMemberS)
		if !ok {
			return nil, "", fmt.Errorf("items: a concurrency group in %s without %s", groupsPartition, parentSK)
		}
		names = append(names, v.Value)
	}
	next := ""
	if last != nil && len(names) > 0 {
		next = names[len(names)-1]
	}
	return names, next, nil
}

// Acquire implements concurrency.Store with the transaction of
// docs/data-model.md "Concurrency slot": the group's holders gain the job
// while they number fewer than its limit, and the job, still at the
// member's version, becomes runnable, leaving the group's queue for the
// runnable indexes and its pipeline's share of its queue.
func (s Concurrency) Acquire(ctx context.Context, group string, m concurrency.Member) error {
	j, err := provisionGet[Job](ctx, s.Table, JobKey(m.JobID))
	if err != nil {
		return err
	}
	if j.Version != m.Version || (j.State != state.JobLimiting && j.State != state.JobLimited) {
		return fmt.Errorf("job %s is %s at version %d: %w", j.ID, j.State, j.Version, concurrency.ErrLost)
	}
	created, err := j.created()
	if err != nil {
		return err
	}
	j.SetRunnable(s.now())
	upd := s.Table.DeadlinesAt(runnableSet(expression.Set(expression.Name("state"), expression.Value(state.JobRunnable)).
		Set(expression.Name("version"), expression.Value(j.Version.Next())).
		Remove(expression.Name("limited_pk")).
		Remove(expression.Name("limited_sk")), j),
		state.EntityJob, state.Job.Timers(j.State, state.JobRunnable), created)
	holders := expression.Name("holders")
	tx := new(store.Tx).
		Update(ConcurrencyGroupKey(group),
			expression.Add(holders, expression.Value(&types.AttributeValueMemberSS{Value: []string{j.ID}})).
				Set(expression.Name(parentPK), expression.Value(groupsPartition)).
				Set(expression.Name(parentSK), expression.Value(group)),
			expression.AttributeNotExists(holders).Or(expression.Size(holders).LessThan(expression.Value(j.ConcurrencyLimit)))).
		Update(JobKey(j.ID), upd, expression.Name("version").Equal(expression.Value(j.Version)))
	if j.PipelineID != "" {
		tx.Update(ShareKey(j.QueueID, j.PipelineID), shareRunnable(1), expression.ConditionBuilder{})
	}
	return lost(s.Table.Write(ctx, tx))
}

// Wait implements concurrency.Store.
func (s Concurrency) Wait(ctx context.Context, m concurrency.Member) error {
	_, err := s.Table.Update(ctx, JobKey(m.JobID),
		expression.Set(expression.Name("state"), expression.Value(state.JobLimited)).
			Set(expression.Name("version"), expression.Value(m.Version.Next())),
		expression.Name("version").Equal(expression.Value(m.Version)).
			And(expression.Name("state").Equal(expression.Value(state.JobLimiting))))
	return lost(err)
}

// Release implements concurrency.Store: the group's holders lose the job,
// and the job leaves the group's queue. Removing an absent set element or
// attribute changes nothing, and either item may be gone, so it is
// idempotent.
func (s Concurrency) Release(ctx context.Context, group, jobID string) error {
	for key, upd := range map[store.Key]expression.UpdateBuilder{
		ConcurrencyGroupKey(group): expression.Delete(expression.Name("holders"), expression.Value(&types.AttributeValueMemberSS{Value: []string{jobID}})),
		JobKey(jobID):              expression.Remove(expression.Name("limited_pk")).Remove(expression.Name("limited_sk")),
	} {
		if _, err := s.Table.Update(ctx, key, upd, expression.ConditionBuilder{}); err != nil && !errors.Is(err, store.ErrNotFound) {
			return err
		}
	}
	return nil
}

// lost maps a failed condition to concurrency.ErrLost.
func lost(err error) error {
	if store.Refused(err) {
		return errors.Join(concurrency.ErrLost, err)
	}
	return err
}
