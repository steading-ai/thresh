package reactor

import "context"

// Conditional makes h's refused effect count as handled. h's effect is one
// conditional write or transaction, on its target's version or on the
// effect not existing yet (docs/adr/0003-events-and-deadlines.md,
// "Idempotency"). A redelivered record finds its effect already written,
// and a record older than its target's state, or one whose target another
// writer has moved on, finds the condition no longer holds; either way
// refused reports it, and the record is done. Any other error is
// returned, so the record is retried.
func Conditional(refused func(error) bool, h Handler) Handler {
	return func(ctx context.Context, c Change) error {
		if err := h(ctx, c); err != nil && !refused(err) {
			return err
		}
		return nil
	}
}
