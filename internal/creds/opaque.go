package creds

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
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

// Opaque returns prefix and 32 random bytes in unpadded base64url, 43
// characters, inside the agent redactor's alphabet and length window
// (docs/security.md "Credentials").
func Opaque(prefix string) (string, error) {
	b := make([]byte, opaqueBytes)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("creds: %w", err)
	}
	return prefix + base64.RawURLEncoding.EncodeToString(b), nil
}

// agentAttempts bounds IssueAgent's retries when concurrent registrations
// of one environment race.
const agentAttempts = 5

// IssueAgent issues the agent access token of envID's agent. A repeated
// registration calls it again: the new token replaces the live one in the
// same write, so at most one is live (docs/security.md "Acquisition
// token"). Of concurrent registrations, each that loses rereads and
// replaces the winner's token. It doesn't check the environment's state:
// the caller registers only an environment its state machine says is live,
// since an environment terminated before any registration has no token to
// refuse a new one with.
func (s *Service) IssueAgent(ctx context.Context, envID string) (string, error) {
	for range agentAttempts {
		previous, err := s.Records.LiveAgent(ctx, envID)
		if err != nil {
			return "", err
		}
		token, err := Opaque(PrefixAgent)
		if err != nil {
			return "", err
		}
		err = s.Records.ReplaceAgent(ctx, Record{Hash: Hash(token), Kind: KindAgent, EnvID: envID}, previous, s.now())
		switch {
		case err == nil:
			return token, nil
		case !errors.Is(err, ErrConflict):
			return "", err
		}
	}
	return "", fmt.Errorf("creds: agent token of %s: %w", envID, ErrConflict)
}

// IssueJob issues the job token of jobID, running in envID.
func (s *Service) IssueJob(ctx context.Context, envID, jobID string) (string, error) {
	return s.issueOpaque(ctx, PrefixJob, Record{Kind: KindJob, EnvID: envID, JobID: jobID})
}

func (s *Service) issueOpaque(ctx context.Context, prefix string, r Record) (string, error) {
	token, err := Opaque(prefix)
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
	r, finishOnly, err := s.ResolveJob(ctx, token)
	if err != nil {
		return Record{}, err
	}
	if r.JobID != jobID {
		return Record{}, ErrWrongJob
	}
	if finishOnly && use != UseFinish {
		return Record{}, ErrTokenRevoked
	}
	return r, nil
}

// ResolveJob returns the record of a job token that is still accepted
// for something, and whether that is finish alone: true once the job has
// an outcome, until its environment is terminated.
func (s *Service) ResolveJob(ctx context.Context, token string) (r Record, finishOnly bool, err error) {
	r, err = s.lookup(ctx, token, PrefixJob, KindJob)
	if err != nil {
		return Record{}, false, err
	}
	switch r.Revocation {
	case "":
		return r, false, nil
	case Outcome:
		return r, true, nil
	}
	return Record{}, false, ErrTokenRevoked
}

// lookup finds the record of an opaque token of kind.
func (s *Service) lookup(ctx context.Context, token, prefix string, kind Kind) (Record, error) {
	if !WellFormed(token, prefix) {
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

// WellFormed reports whether token is prefix and an opaque body of the
// length Opaque makes.
func WellFormed(token, prefix string) bool {
	body, ok := strings.CutPrefix(token, prefix)
	return ok && len(body) == base64.RawURLEncoding.EncodedLen(opaqueBytes)
}
