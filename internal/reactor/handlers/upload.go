package handlers

import (
	"context"

	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/reactor"
)

// Upload registers the application of pipeline uploads: an upload's
// creation, pending, has it applied or rejected (build.Uploads.Apply), and
// then its build evaluated, which releases the steps the upload inserted.
// Apply's own writes to the upload, while it is pending, start nothing.
// Apply writes more than one transaction, each of which a redelivery
// repeats harmlessly: the items it writes are named by the upload, and an
// upload no longer pending is left alone.
func Upload(reg *reactor.Registry, u *build.Uploads, e *build.Evaluator) {
	reg.Register(reactor.EntityUpload, func(c reactor.Change) bool {
		up, ok := c.New.(build.Upload)
		return ok && c.Old == nil && up.State == build.UploadPending
	}, func(ctx context.Context, c reactor.Change) error {
		up := c.New.(build.Upload)
		if err := u.Apply(ctx, up.JobID, up.UUID); err != nil {
			return err
		}
		return e.Evaluate(ctx, up.BuildID)
	})
}
