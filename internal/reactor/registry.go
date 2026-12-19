package reactor

import (
	"context"
	"errors"
)

// Handler applies a change's consequences. Delivery is at least once, so a
// handler must be idempotent: its effect is one conditional write or
// transaction, wrapped in Conditional. A handler that wrote twice and failed
// between the writes would find the first refused on redelivery, and
// Conditional would end it before the second.
type Handler func(ctx context.Context, c Change) error

// Predicate selects the changes a handler wants, such as a job's state
// entering runnable. New is nil when the change removed the item, and Old
// when it created it.
type Predicate func(c Change) bool

// Registry routes each change to the handlers registered for its entity
// whose predicate it meets.
type Registry struct {
	routes []route
}

type route struct {
	entity Entity
	when   Predicate
	handle Handler
}

// Register adds a handler for the entity's changes that meet when; a nil
// when selects every change to the entity.
func (r *Registry) Register(entity Entity, when Predicate, h Handler) {
	r.routes = append(r.routes, route{entity: entity, when: when, handle: h})
}

// Dispatch runs every handler the change selects, in registration order,
// and joins their errors. A later handler runs even when an earlier one
// fails: the record is redelivered either way, and each is idempotent.
func (r *Registry) Dispatch(ctx context.Context, c Change) error {
	var errs []error
	for _, rt := range r.routes {
		if rt.entity != c.Entity || (rt.when != nil && !rt.when(c)) {
			continue
		}
		if err := rt.handle(ctx, c); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// DetachedError is a detached handler's failure.
type DetachedError struct{ Err error }

func (e *DetachedError) Error() string { return "detached: " + e.Err.Error() }

// Unwrap returns the handler's error.
func (e *DetachedError) Unwrap() error { return e.Err }

// Detached marks h's failure as one that holds back nothing else: its
// record is reported failed, so it is delivered again, but the item's
// later records are still handled. h's effect must not need the item's
// earlier records' effects to be in place, nor be one the later records'
// handlers need.
func Detached(h Handler) Handler {
	return func(ctx context.Context, c Change) error {
		if err := h(ctx, c); err != nil {
			return &DetachedError{Err: err}
		}
		return nil
	}
}

// detached reports whether err is made only of detached handlers'
// failures.
func detached(err error) bool {
	parts := []error{err}
	if j, ok := err.(interface{ Unwrap() []error }); ok {
		parts = j.Unwrap()
	}
	for _, p := range parts {
		var d *DetachedError
		if !errors.As(p, &d) {
			return false
		}
	}
	return len(parts) > 0
}
