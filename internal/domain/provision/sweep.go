package provision

import (
	"context"
	"errors"
	"slices"

	"github.com/steading-ai/thresh/internal/domain/state"
)

// WithdrawBatch is the most acquisition tokens Published.Delete takes at
// once: SSM's DeleteParameters deletes up to 10 parameters a call
// (https://docs.aws.amazon.com/systems-manager/latest/APIReference/API_DeleteParameters.html).
const WithdrawBatch = 10

// Published lists and deletes the acquisition tokens in the parameter
// store. The store is the account's, not the deployment's, so it can hold
// tokens of environments another deployment's table keeps.
type Published interface {
	// Page returns the environments of up to limit tokens after cursor,
	// and the cursor of the next page, or "" after the last one. A
	// cursor the store no longer honours starts over: Page returns no
	// environments and "".
	Page(ctx context.Context, cursor string, limit int) (envIDs []string, next string, err error)
	// Delete deletes the tokens of up to WithdrawBatch environments,
	// within the store's rate; a token already gone counts as deleted.
	Delete(ctx context.Context, envIDs []string) error
}

// TokenSweep is the reconciler step that deletes the acquisition tokens
// of environments that have ended, which a withdrawal the parameter store
// throttled, or one whose record went to the stream recovery queue, left
// behind. It deletes only the tokens of environments its own Store holds
// in a terminal state: a token of an environment the Store doesn't know
// may be another deployment's, and one of a live environment is still
// needed or Registered's to withdraw.
//
// Its failures never fail the reconciler's pass: a pass that fails is
// delivered again, and a role without the parameter store's permissions
// would fail every one. A failed page is reported to Error and left
// where it was, for the next pass.
type TokenSweep struct {
	Store     Store
	Published Published
	// Error receives each failure, with the cursor it stopped at;
	// discarded when nil.
	Error func(ctx context.Context, msg string, args ...any)
}

// Name implements timers.Step.
func (TokenSweep) Name() string { return "acquisition-tokens" }

// Sweep implements timers.Step: it reads pages of at most WithdrawBatch
// tokens, up to limit in all, and deletes those of ended environments one
// call a page. A cursor may count positions, as Moto's does, so deleting
// from a page would make the next page skip as many tokens; after a page
// it deleted from, Sweep reads from the same cursor again, and moves on
// past a page once it has nothing left to delete there but what it has
// just deleted, which a store may go on listing for a moment. On a
// failure, of the parameter store or of the Store, it deletes nothing
// more, reports the failure and returns the cursor it was given, which
// ends the step for this pass without failing it.
func (s TokenSweep) Sweep(ctx context.Context, cursor string, limit int) (string, int, error) {
	handled := 0
	var deleted []string
	for handled < limit {
		ids, next, err := s.Published.Page(ctx, cursor, min(limit-handled, WithdrawBatch))
		if err != nil {
			return s.failed(ctx, cursor, "listing acquisition tokens", err)
		}
		handled += len(ids)
		ended, err := s.ended(ctx, ids)
		if err != nil {
			return s.failed(ctx, cursor, "reading the environments of acquisition tokens", err)
		}
		ended = slices.DeleteFunc(ended, func(id string) bool { return slices.Contains(deleted, id) })
		if len(ended) == 0 {
			return next, handled, nil
		}
		if err := s.Published.Delete(ctx, ended); err != nil {
			return s.failed(ctx, cursor, "deleting acquisition tokens", err)
		}
		deleted = ended
	}
	return cursor, handled, nil
}

// failed reports err, unless the step's share of the pass ran out, and
// leaves the cursor where it was.
func (s TokenSweep) failed(ctx context.Context, cursor, what string, err error) (string, int, error) {
	if ctx.Err() == nil && s.Error != nil {
		s.Error(ctx, "acquisition-token sweep: "+what+" failed; the next pass tries again", "cursor", cursor, "error", err.Error())
	}
	return cursor, 0, nil
}

// ended returns those of ids whose environments the Store holds in a
// terminal state.
func (s TokenSweep) ended(ctx context.Context, ids []string) ([]string, error) {
	var out []string
	for _, id := range ids {
		env, err := s.Store.Env(ctx, id)
		if errors.Is(err, ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if state.Env.Terminal(env.State) {
			out = append(out, id)
		}
	}
	return out, nil
}
