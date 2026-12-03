package creds

import "context"

// RevokeJobToken revokes the job tokens of jobID, running in envID, as
// its outcome requires: they stay accepted for finish only (the domain's
// RevokeJobToken effect).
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
		if err := s.Records.Revoke(ctx, r.Hash, Outcome, now); err != nil {
			return err
		}
	}
	return nil
}

// RevokeAgentToken revokes everything envID holds when it is terminated
// or failed: its agent access tokens, its job tokens, finish included,
// and its acquisition token (the domain's RevokeAgentToken effect).
func (s *Service) RevokeAgentToken(ctx context.Context, envID string) error {
	now := s.now()
	for _, kind := range []Kind{KindAgent, KindJob, KindAcquisition} {
		records, err := s.Records.ByEnvironment(ctx, envID, kind)
		if err != nil {
			return err
		}
		for _, r := range records {
			if err := s.Records.Revoke(ctx, r.Hash, Terminated, now); err != nil {
				return err
			}
		}
	}
	return nil
}
