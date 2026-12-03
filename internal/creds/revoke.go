package creds

import (
	"context"
	"errors"
)

// RevokeJobToken revokes the job tokens of jobID, running in envID, as
// its outcome requires: they stay accepted for finish only (the domain's
// RevokeJobToken effect). It revokes the tokens issued before it lists
// them, so the caller orders it after the job's acquire, which the job's
// state machine does: the outcome follows acquire.
func (s *Service) RevokeJobToken(ctx context.Context, envID, jobID string) error {
	records, err := s.Records.ByEnvironment(ctx, envID, KindJob)
	if err != nil {
		return err
	}
	now := s.now()
	for _, r := range records {
		if r.JobID != jobID {
			continue
		}
		if err := s.Records.Revoke(ctx, r.Hash, Outcome, now); err != nil && !errors.Is(err, ErrTokenRevoked) {
			return err
		}
	}
	return nil
}

// RevokeAgentToken revokes everything envID holds when it is terminated
// or failed: its agent access tokens, its job tokens, finish included,
// and its acquisition token (the domain's RevokeAgentToken effect). A
// token already revoked for another reason keeps that reason. Like
// RevokeJobToken, it revokes what was issued before it lists, and the
// environment's state machine issues nothing once it is terminated.
func (s *Service) RevokeAgentToken(ctx context.Context, envID string) error {
	now := s.now()
	for _, kind := range []Kind{KindAgent, KindJob, KindAcquisition} {
		records, err := s.Records.ByEnvironment(ctx, envID, kind)
		if err != nil {
			return err
		}
		for _, r := range records {
			if err := s.Records.Revoke(ctx, r.Hash, Terminated, now); err != nil && !errors.Is(err, ErrTokenRevoked) {
				return err
			}
		}
	}
	return nil
}

// SpendAcquisitions spends envID's acquisition tokens once its agent has
// acquired its job, after which a registration with one is refused
// (docs/security.md "Acquisition token"). A token already spent or revoked
// stays as it is.
func (s *Service) SpendAcquisitions(ctx context.Context, envID string) error {
	records, err := s.Records.ByEnvironment(ctx, envID, KindAcquisition)
	if err != nil {
		return err
	}
	now := s.now()
	for _, r := range records {
		if r.Revocation != "" {
			continue
		}
		if err := s.Records.Revoke(ctx, r.Hash, Spent, now); err != nil && !errors.Is(err, ErrTokenRevoked) {
			return err
		}
	}
	return nil
}
