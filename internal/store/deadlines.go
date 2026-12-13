package store

import (
	"fmt"
	"hash/fnv"
	"slices"
	"time"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/steading-ai/thresh/internal/domain/state"
)

// Deadlines decides the deadline attributes a transition writes
// (docs/adr/0003-events-and-deadlines.md "Deadlines are data").
type Deadlines struct {
	// After is how long after the transition that arms it each kind falls
	// due. A kind it doesn't name is neither armed nor disarmed, so its
	// attributes are never written and no timer for it fires.
	After map[state.TimerKind]time.Duration
	// Now is the clock due times count from; time.Now when nil.
	Now func() time.Time
}

func (d Deadlines) now() time.Time {
	if d.Now == nil {
		return time.Now()
	}
	return d.Now()
}

// Due formats a deadline's due time as the item holds it: RFC 3339 in UTC
// with three fractional digits (docs/data-model.md "Timestamps").
func Due(t time.Time) string { return t.UTC().Format(state.DueLayout) }

// DueShards is how many partitions the due index spreads items over.
const DueShards = 16

// NextDue and DuePK are the attributes the due index lists an item by.
const (
	NextDue = "next_due"
	DuePK   = "due_pk"
)

// DuePartition is the due index partition of an item whose next_due is
// next: a hash of it, so items spread over the partitions as their due
// times differ.
func DuePartition(next string) string {
	h := fnv.New32a()
	_, _ = h.Write([]byte(next))
	return fmt.Sprintf("DUE#%d", h.Sum32()%DueShards)
}

// SetNextDue adds to u next_due at next, a due time as Due formats it,
// and its partition.
func SetNextDue(u expression.UpdateBuilder, next string) expression.UpdateBuilder {
	return setNextDue(u, next)
}

// ClearNextDue adds to u the removal of next_due and due_pk, which takes
// the item out of the due index.
func ClearNextDue(u expression.UpdateBuilder) expression.UpdateBuilder {
	return u.Remove(expression.Name(NextDue)).Remove(expression.Name(DuePK))
}

// setNextDue adds to u next_due at next and its partition.
func setNextDue(u expression.UpdateBuilder, next string) expression.UpdateBuilder {
	return u.Set(expression.Name(NextDue), expression.Value(next)).
		Set(expression.Name(DuePK), expression.Value(DuePartition(next)))
}

// SetDeadlines sets the deadlines the table's writers arm and disarm.
func (t *Table) SetDeadlines(d Deadlines) { t.deadlines = d }

// Deadlines adds to u what tm does to entity's deadlines: for each armed
// kind, the epoch incremented and the due time set; for each disarmed
// kind, the epoch incremented and the due time removed. A kind the
// table's Deadlines doesn't name is not armed, and its disarm only removes
// the due time, which an item that never armed it doesn't hold: a writer
// configured without a kind still ends a deadline another writer armed,
// and items.Deadlines' Epoch takes a deadline with no due time for one
// already ended. Kinds of another entity are left out. The caller writes
// u in the same conditional write as the state change.
//
// It also keeps next_due at or before the earliest due time the item
// holds, so the due index lists the item by the time it's first due
// (docs/adr/0003-events-and-deadlines.md, "Reconciler"). A move whose
// held kinds (state.Timers.Held) are never armed knows every due time the
// item keeps: next_due is the earliest it arms, or removed with due_pk
// when it arms none and disarms some. A move that may leave a kind armed
// whose due time it doesn't know sets next_due to now when it arms a kind,
// for the reconciler's next pass to set it exactly, and leaves it when it
// only disarms, since what was earliest is still no later than what
// remains.
func (t *Table) Deadlines(u expression.UpdateBuilder, entity state.Entity, tm state.Timers) expression.UpdateBuilder {
	return t.DeadlinesAt(u, entity, tm, nil)
}

// DeadlinesAt is Deadlines with times the caller gives in at: the due
// time of an armed kind whose duration is the item's own
// (state.TimerKind.OwnDuration), and the creation time an armed kind
// counted from creation (state.TimerKind.FromCreation) adds its duration
// to, which counts from now when at doesn't hold it. A kind of its own
// duration is always configured: it is armed when at holds its due time,
// and its disarm moves its epoch on.
func (t *Table) DeadlinesAt(u expression.UpdateBuilder, entity state.Entity, tm state.Timers, at map[state.TimerKind]time.Time) expression.UpdateBuilder {
	var now time.Time
	var armed []string
	for _, k := range tm.Arm {
		if k.Entity() != entity {
			continue
		}
		due, ok := at[k]
		if !k.OwnDuration() {
			var after time.Duration
			if after, ok = t.deadlines.After[k]; ok {
				if now.IsZero() {
					now = t.deadlines.now()
				}
				from := now
				if created, given := at[k]; given && k.FromCreation() {
					from = created
				}
				due = from.Add(after)
			}
		}
		if !ok {
			continue
		}
		u = arm(u, k, due)
		armed = append(armed, Due(due))
	}
	disarmed := false
	for _, k := range tm.Disarm {
		if k.Entity() != entity || slices.Contains(tm.Arm, k) {
			continue
		}
		disarmed = true
		u = u.Remove(expression.NameNoDotSplit(k.DueAttribute()))
		if t.configured(k) {
			u = u.Add(expression.NameNoDotSplit(k.EpochAttribute()), expression.Value(1))
		}
	}
	switch held := t.held(entity, tm); {
	case len(armed) > 0 && held:
		if now.IsZero() {
			now = t.deadlines.now()
		}
		u = setNextDue(u, Due(now))
	case len(armed) > 0:
		u = setNextDue(u, slices.Min(armed))
	case disarmed && !held:
		u = ClearNextDue(u)
	}
	return u
}

// configured reports whether the table's writers arm kind k: its duration
// is the deployment's or the item's own.
func (t *Table) configured(k state.TimerKind) bool {
	_, ok := t.deadlines.After[k]
	return ok || k.OwnDuration()
}

// held reports whether an item of entity may keep, after tm, a kind armed
// whose due time tm doesn't give: one of tm's held kinds when tm is
// entity's own move, and otherwise any kind of entity tm neither arms nor
// disarms. A kind the writers never arm is never held.
func (t *Table) held(entity state.Entity, tm state.Timers) bool {
	for _, k := range state.TimerKinds() {
		if k.Entity() != entity || !t.configured(k) {
			continue
		}
		if tm.Entity == entity && slices.Contains(tm.Held, k) ||
			tm.Entity != entity && !slices.Contains(tm.Arm, k) && !slices.Contains(tm.Disarm, k) {
			return true
		}
	}
	return false
}

// Rearm adds to u the arming of kind k again, due the deployment's
// duration for k from now, as a write that renews a deadline without a
// transition does, such as a heartbeat (docs/adr/0003-events-and-deadlines.md).
// It reports false, and returns u as it is, when the deployment configures
// no duration for k, which is then never armed. It adds to u, so u isn't
// used again apart from the result. A renewal moves k's due time later, so
// it leaves next_due, still no later than the item's earliest due time.
func (t *Table) Rearm(u expression.UpdateBuilder, k state.TimerKind) (expression.UpdateBuilder, bool) {
	after, ok := t.deadlines.After[k]
	if !ok {
		return u, false
	}
	return arm(u, k, t.deadlines.now().Add(after)), true
}

// ArmAt adds to u the arming of deadline k again at due, without a
// transition, such as a change of the job's timeout. due may be earlier
// than the item's next_due, so next_due becomes now, for the reconciler's
// next pass to set exactly.
func (t *Table) ArmAt(u expression.UpdateBuilder, k state.TimerKind, due time.Time) expression.UpdateBuilder {
	return setNextDue(arm(u, k, due), Due(t.deadlines.now()))
}

// arm adds to u the arming of deadline k at due: its epoch moved on and
// its due time set. A kind tm both arms and disarms is armed: one update
// can't both set and remove an attribute.
func arm(u expression.UpdateBuilder, k state.TimerKind, due time.Time) expression.UpdateBuilder {
	return u.Add(expression.NameNoDotSplit(k.EpochAttribute()), expression.Value(1)).
		Set(expression.NameNoDotSplit(k.DueAttribute()), expression.Value(Due(due)))
}

// CreateDeadlines adds to item, an entity's new item, what tm arms of
// entity's deadlines: each epoch at 1, and its due time; and next_due, the
// earliest of them, with its partition.
func (t *Table) CreateDeadlines(item Item, entity state.Entity, tm state.Timers) {
	var now time.Time
	var next string
	for _, k := range tm.Arm {
		after, ok := t.deadlines.After[k]
		if !ok || k.Entity() != entity {
			continue
		}
		if now.IsZero() {
			now = t.deadlines.now()
		}
		due := Due(now.Add(after))
		item[k.EpochAttribute()] = &types.AttributeValueMemberN{Value: "1"}
		item[k.DueAttribute()] = &types.AttributeValueMemberS{Value: due}
		if next == "" || due < next {
			next = due
		}
	}
	if next != "" {
		item[NextDue] = &types.AttributeValueMemberS{Value: next}
		item[DuePK] = &types.AttributeValueMemberS{Value: DuePartition(next)}
	}
}
