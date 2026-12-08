// Package meter counts the DynamoDB capacity a unit of work consumes, such
// as one edge request or one Lambda invocation, so its log line can name
// it. The store adds what each call it makes consumed to the meter its
// context carries; the code that started the unit of work reads the total.
package meter

import (
	"context"
	"sync"
	"time"
)

// Meter is the capacity one unit of work consumed. It is safe for
// concurrent use.
type Meter struct {
	mu    sync.Mutex
	units float64
	calls int
}

type key struct{}

// Start returns a context carrying a new meter, and the meter.
func Start(ctx context.Context) (context.Context, *Meter) {
	m := &Meter{}
	return context.WithValue(ctx, key{}, m), m
}

// Add counts one call that consumed units against ctx's meter, if it
// carries one.
func Add(ctx context.Context, units float64) {
	m, ok := ctx.Value(key{}).(*Meter)
	if !ok {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.units += units
	m.calls++
}

// CapacityUnits is the capacity units the calls counted consumed.
func (m *Meter) CapacityUnits() float64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.units
}

// Calls is how many calls were counted.
func (m *Meter) Calls() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.calls
}

// Invocation wraps a Lambda handler so each invocation is metered and
// logged as "invocation" with the function's name, its duration, its
// error if any, and the DynamoDB calls and capacity units it consumed.
// info is the logger's method that logs at level info, such as
// slog.Logger's InfoContext.
func Invocation[E, R any](info func(ctx context.Context, msg string, args ...any), function string, h func(context.Context, E) (R, error)) func(context.Context, E) (R, error) {
	return func(ctx context.Context, ev E) (R, error) {
		start := time.Now()
		ctx, m := Start(ctx)
		res, err := h(ctx, ev)
		attrs := []any{
			"function", function, "duration_ms", time.Since(start).Milliseconds(),
			"dynamodb_calls", m.Calls(), "capacity_units", m.CapacityUnits(),
		}
		if err != nil {
			attrs = append(attrs, "error", err.Error())
		}
		info(ctx, "invocation", attrs...)
		return res, err
	}
}
