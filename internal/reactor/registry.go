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
