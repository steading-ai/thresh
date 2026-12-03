package creds

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"strings"
	"time"

	"github.com/steading-ai/thresh/internal/creds/keys"
)

// opaqueBytes is the random part of an opaque token, before encoding.
const opaqueBytes = 32

// Service issues, verifies and revokes credentials.
type Service struct {
	Records Records
	Keys    keys.Keys
	// SigningKey is the ID of the key that signs new acquisition tokens.
	SigningKey string
	// Now is the clock; time.Now when nil.
	Now func() time.Time
}

func (s *Service) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

// opaque returns prefix and 32 random bytes in unpadded base64url, 43
// characters, inside the agent redactor's alphabet and length window
// (docs/security.md "Credentials").
func opaque(prefix string) (string, error) {
	b := make([]byte, opaqueBytes)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("creds: %w", err)
	}
	return prefix + base64.RawURLEncoding.EncodeToString(b), nil
}

// IssueAgent issues the agent access token of envID's agent. A repeated
// registration calls it again: the environment's earlier agent tokens are
// revoked as Replaced, so at most one is live (docs/security.md
// "Acquisition token").
func (s *Service) IssueAgent(ctx context.Context, envID string) (string, error) {
	earlier, err := s.Records.ByEnvironment(ctx, envID, KindAgent)
	if err != nil {
		return "", err
	}
	now := s.now()
	for _, r := range earlier {
		if r.Revocation == "" {
			if err := s.Records.Revoke(ctx, r.Hash, Replaced, now); err != nil {
				return "", err
			}
		}
	}
	return s.issueOpaque(ctx, PrefixAgent, Record{Kind: KindAgent, EnvID: envID})
}

// IssueJob issues the job token of jobID, running in envID.
func (s *Service) IssueJob(ctx context.Context, envID, jobID string) (string, error) {
	return s.issueOpaque(ctx, PrefixJob, Record{Kind: KindJob, EnvID: envID, JobID: jobID})
}

func (s *Service) issueOpaque(ctx context.Context, prefix string, r Record) (string, error) {
	token, err := opaque(prefix)
	if err != nil {
		return "", err
	}
	r.Hash = Hash(token)
	if err := s.Records.Create(ctx, r); err != nil {
		return "", err
	}
	return token, nil
}

// VerifyAgent returns the record of a live agent access token.
func (s *Service) VerifyAgent(ctx context.Context, token string) (Record, error) {
	r, err := s.lookup(ctx, token, PrefixAgent, KindAgent)
	if err != nil {
		return Record{}, err
	}
	if r.Revocation != "" {
		return Record{}, ErrTokenRevoked
	}
	return r, nil
}

// Use is what a job token is presented for.
type Use int

// The uses a job token's acceptance depends on.
const (
	// UseAny is any job-scoped operation.
	UseAny Use = iota
	// UseFinish is job.finish, which a job token may still make after its
	// job's outcome, until its environment is terminated.
	UseFinish
)

// VerifyJob returns the record of a job token accepted for use on jobID.
func (s *Service) VerifyJob(ctx context.Context, token, jobID string, use Use) (Record, error) {
	r, err := s.lookup(ctx, token, PrefixJob, KindJob)
	if err != nil {
		return Record{}, err
	}
	if r.JobID != jobID {
		return Record{}, ErrWrongJob
	}
	switch {
	case r.Revocation == "":
	case r.Revocation == Outcome && use == UseFinish:
	default:
		return Record{}, ErrTokenRevoked
	}
	return r, nil
}

// lookup finds the record of an opaque token of kind.
func (s *Service) lookup(ctx context.Context, token, prefix string, kind Kind) (Record, error) {
	body, ok := strings.CutPrefix(token, prefix)
	if !ok || base64.RawURLEncoding.DecodedLen(len(body)) != opaqueBytes {
		return Record{}, ErrTokenMalformed
	}
	r, err := s.Records.Get(ctx, Hash(token))
	if err != nil {
		return Record{}, err
	}
	if r.Kind != kind {
		return Record{}, ErrTokenUnknown
	}
	if !r.Expiry.IsZero() && !s.now().Before(r.Expiry) {
		return Record{}, ErrTokenExpired
	}
	return r, nil
}
