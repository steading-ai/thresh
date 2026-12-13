package items

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/steading-ai/thresh/internal/store"
)

// A credential's key is CRED#<sha256 of its token>, and docs/security.md
// promises that no log holds a token's hash. The store names the key of
// the item an error is about, so every failure of a credential's read or
// write is reported through keyless, which drops it.

// keylessError is err described without any key, and unwrapping to it, so
// errors.Is and errors.As still find the store's sentinels and types.
type keylessError struct {
	what string
	err  error
}

func (e *keylessError) Error() string { return "items: " + e.what + ": " + cause(e.err) }

func (e *keylessError) Unwrap() error { return e.err }

// keyless reports err, a failure of what, without the keys its text
// names.
func keyless(what string, err error) error {
	if err == nil {
		return nil
	}
	return &keylessError{what: what, err: err}
}

// cause describes err by what the store's wrapping wraps, since only the
// store's errors name keys: a cancelled transaction or failed condition
// by its reason, joined errors each in turn, and anything else by the
// first error the store didn't write, such as DynamoDB's, which keeps its
// operation and request ID.
func cause(err error) string {
	for {
		switch x := err.(type) {
		case *store.TxError:
			return fmt.Sprintf("transaction cancelled by action %d (%s): %s", x.Index, x.Action, x.Code)
		case *store.ConditionError:
			return "its condition doesn't hold"
		case interface{ Unwrap() []error }:
			var parts []string
			for _, e := range x.Unwrap() {
				parts = append(parts, cause(e))
			}
			return strings.Join(parts, "; ")
		}
		next := errors.Unwrap(err)
		if next == nil || !strings.HasPrefix(err.Error(), "store: ") {
			return err.Error()
		}
		err = next
	}
}

// withoutKey reports a failed read of a credential without its key.
func withoutKey(err error) error { return keyless("reading a credential", err) }

// writeAttempts bounds the sends of a credential's transaction that
// DynamoDB cancels for a conflict with another write or for throttling.
const writeAttempts = 3

// write sends tx, again when DynamoDB cancels it for a reason a retry may
// get past, and reports a failure without the key of any action, which
// may be a credential's.
func write(ctx context.Context, t *store.Table, tx *store.Tx) error {
	var err error
	for attempt := range writeAttempts {
		if attempt > 0 {
			// Outlast the conflicting transaction, which usually clears
			// within milliseconds.
			select {
			case <-ctx.Done():
				return keyless("writing a credential", err)
			case <-time.After(time.Duration(10+rand.IntN(40)) * time.Millisecond):
			}
		}
		err = t.Write(ctx, tx)
		var txErr *store.TxError
		if !errors.As(err, &txErr) || !txErr.Retryable() {
			break
		}
	}
	return keyless("writing a credential", err)
}
