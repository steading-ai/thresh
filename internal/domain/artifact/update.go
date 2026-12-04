package artifact

import (
	"context"
	"errors"
	"fmt"
	"slices"
)

// StateUpdate is one artifact's terminal state, as the agent reports it.
type StateUpdate struct {
	ID    string
	State State
	// Parts are the multipart upload's uploaded parts.
	Parts []Part
}

// Update records the terminal states of job jobID's artifacts
// (docs/specs/009-artifacts.md "artifacts.batch.update"). Finishing a
// multipart artifact completes its upload from the reported parts, and
// an error aborts it. A state an artifact already has is accepted again
// and changes nothing, so a repeated update, or a second error, neither
// fails nor aborts twice; an error reported for a finished artifact
// leaves it finished, since its object is whole.
func (s *Service) Update(ctx context.Context, c Caller, jobID string, us []StateUpdate) error {
	if len(us) == 0 {
		return fmt.Errorf("%w: no artifact states", ErrInvalid)
	}
	for _, u := range us {
		if u.ID == "" || (u.State != Finished && u.State != Error) {
			return fmt.Errorf("%w: a state needs an artifact id and the state finished or error", ErrInvalid)
		}
	}
	j, err := s.job(ctx, c, jobID)
	if err != nil {
		return err
	}
	for _, u := range us {
		a, err := s.Store.Artifact(ctx, j.BuildID, u.ID)
		if errors.Is(err, ErrNotFound) || (err == nil && a.JobID != j.ID) {
			return fmt.Errorf("%w: artifact %s of job %s", ErrForbidden, u.ID, jobID)
		}
		if err != nil {
			return err
		}
		if err := s.settle(ctx, a, u); err != nil {
			return err
		}
	}
	return nil
}

// settle moves a to u's state, once.
func (s *Service) settle(ctx context.Context, a Artifact, u StateUpdate) error {
	switch {
	case a.State == u.State, a.State == Finished && u.State == Error:
		return nil
	case a.State == Error:
		return fmt.Errorf("%w: artifact %s failed, so it can't finish", ErrConflict, a.ID)
	}
	if a.UploadID != "" {
		var err error
		if u.State == Finished {
			err = s.complete(ctx, a, u.Parts)
			if errors.Is(err, ErrNoUpload) {
				err = s.completed(ctx, a)
			}
		} else {
			err = s.Storage.Abort(ctx, a.Key, a.UploadID)
		}
		if err != nil {
			return err
		}
	}
	err := s.Store.SetState(ctx, a.BuildID, a.ID, u.State)
	if !errors.Is(err, ErrStale) {
		return err
	}
	// Another request settled it first; answer as a repeat of that.
	if a, err = s.Store.Artifact(ctx, a.BuildID, a.ID); err != nil {
		return err
	}
	if a.State == New {
		return fmt.Errorf("artifact %s: a write conditioned on its being new failed, yet it is new", a.ID)
	}
	return s.settle(ctx, a, u)
}

// complete completes a's multipart upload from every one of its parts.
func (s *Service) complete(ctx context.Context, a Artifact, parts []Part) error {
	parts = slices.Clone(parts)
	slices.SortFunc(parts, func(x, y Part) int { return x.Number - y.Number })
	if len(parts) != a.Parts {
		return fmt.Errorf("%w: artifact %s has %d parts, not %d", ErrInvalid, a.ID, a.Parts, len(parts))
	}
	for i, p := range parts {
		if p.Number != i+1 || p.ETag == "" {
			return fmt.Errorf("%w: artifact %s needs the ETag of each part from 1 to %d", ErrInvalid, a.ID, a.Parts)
		}
	}
	return s.Storage.Complete(ctx, a.Key, a.UploadID, parts)
}

// completed decides a finish whose upload is gone while a is still new.
// An earlier finish that completed the upload and failed before
// recording it left the whole object, so a's finish may be recorded now;
// otherwise the upload was aborted and a can't finish.
func (s *Service) completed(ctx context.Context, a Artifact) error {
	size, err := s.Storage.Size(ctx, a.Key)
	switch {
	case errors.Is(err, ErrNotFound):
		return fmt.Errorf("%w: artifact %s's upload was aborted, so it can't finish", ErrConflict, a.ID)
	case err != nil:
		return err
	case size != a.FileSize:
		return fmt.Errorf("%w: artifact %s's object is %d bytes, not %d", ErrConflict, a.ID, size, a.FileSize)
	}
	return nil
}
