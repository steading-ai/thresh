// Package receipt carries an idempotency receipt from a native API handler
// into the use case whose write commits it, so the receipt and the work
// it records land in one transaction or neither does (R8).
package receipt

import "github.com/steading-ai/workshop/idempotency"

// Func returns the receipt to commit with a write whose outcome is T: the
// handler's response for that outcome, as Workshop's
// idempotency.ReceiptFor makes it. A nil Func commits none.
type Func[T any] func(T) (idempotency.Write, error)

// For returns f's receipt for v, or nil when f is nil.
func For[T any](f Func[T], v T) (idempotency.Write, error) {
	if f == nil {
		return nil, nil
	}
	return f(v)
}
