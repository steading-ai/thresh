package store

import (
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
		u = Arm(u, k, due)
	}
	for _, k := range tm.Disarm {
		if k.Entity() != entity || armed(tm, k) {
			continue
		}
		u = u.Remove(expression.NameNoDotSplit(k.DueAttribute()))
		if _, ok := t.deadlines.After[k]; ok || k.OwnDuration() {
			u = u.Add(expression.NameNoDotSplit(k.EpochAttribute()), expression.Value(1))
		}
	}
	return u
}

// Rearm adds to u the arming of kind k again, due the deployment's
// duration for k from now, as a write that renews a deadline without a
// transition does, such as a heartbeat (docs/adr/0003-events-and-deadlines.md).
// It reports false, and returns u as it is, when the deployment configures
// no duration for k, which is then never armed. It adds to u, so u isn't
// used again apart from the result.
func (t *Table) Rearm(u expression.UpdateBuilder, k state.TimerKind) (expression.UpdateBuilder, bool) {
	after, ok := t.deadlines.After[k]
	if !ok {
		return u, false
	}
	return Arm(u, k, t.deadlines.now().Add(after)), true
}

// Arm adds to u the arming of deadline k at due: its epoch moved on and
// its due time set.
func Arm(u expression.UpdateBuilder, k state.TimerKind, due time.Time) expression.UpdateBuilder {
	return u.Add(expression.NameNoDotSplit(k.EpochAttribute()), expression.Value(1)).
		Set(expression.NameNoDotSplit(k.DueAttribute()), expression.Value(Due(due)))
}

// armed reports whether tm also arms k, which then wins: one update can't
// both set and remove an attribute.
func armed(tm state.Timers, k state.TimerKind) bool {
	for _, a := range tm.Arm {
		if a == k {
			return true
		}
	}
	return false
}

// CreateDeadlines adds to item, an entity's new item, what tm arms of
// entity's deadlines: each epoch at 1, and its due time.
func (t *Table) CreateDeadlines(item Item, entity state.Entity, tm state.Timers) {
	var now time.Time
	for _, k := range tm.Arm {
		after, ok := t.deadlines.After[k]
		if !ok || k.Entity() != entity {
			continue
		}
		if now.IsZero() {
			now = t.deadlines.now()
		}
		item[k.EpochAttribute()] = &types.AttributeValueMemberN{Value: "1"}
		item[k.DueAttribute()] = &types.AttributeValueMemberS{Value: Due(now.Add(after))}
	}
}
