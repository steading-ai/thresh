// Package creds issues, verifies and revokes the credentials the agent
// presents: the acquisition token, the agent access token and the job
// token (docs/security.md "Credentials", ADR 0004). It stores only
// SHA-256 hashes of tokens, through the Records port, and signs through
// the keys port.
package creds

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"time"
)

// Kind is a credential's kind.
type Kind string

// The agent-facing credential kinds.
const (
	KindAcquisition Kind = "acquisition"
	KindAgent       Kind = "agent"
	KindJob         Kind = "job"
)

// The token prefixes, the upstream ones, so the unmodified agent redacts
// the tokens from job logs (docs/specs/002-authentication-and-credentials.md
// "Token formats").
const (
	PrefixAcquisition = "bkjat_"
	PrefixAgent       = "bkaa_"
	PrefixJob         = "bkaj_"
)

// Revocation says why a credential stopped being accepted.
type Revocation string

// The revocations, from the weakest. Only Outcome can be followed by
// another: a job token revoked at its job's outcome is still accepted for
// finish until its environment is terminated (docs/security.md "Job
// token").
const (
	// Outcome: the job reached an outcome.
	Outcome Revocation = "outcome"
	// Spent: the acquisition token's job was acquired.
	Spent Revocation = "spent"
	// Replaced: a repeated registration issued a new agent access token.
	Replaced Revocation = "replaced"
	// Terminated: the environment was terminated or failed.
	Terminated Revocation = "terminated"
)

// Record is what the store keeps of a credential: never the token.
type Record struct {
	// Hash is the token's SHA-256, in lower-case hex.
	Hash string
	Kind Kind
	// EnvID is the environment the credential belongs to.
	EnvID string
	// JobID is the job an acquisition or job token is for.
	JobID string
	// Expiry is when the credential stops being accepted; zero for none.
	Expiry     time.Time
	Revocation Revocation
	RevokedAt  time.Time
}

// Records stores credential records, keyed by hash.
type Records interface {
	// Create stores r, failing if a record with its hash exists.
	Create(ctx context.Context, r Record) error
	// Get returns the record for hash, strongly consistent, or an error
	// wrapping ErrTokenUnknown.
	Get(ctx context.Context, hash string) (Record, error)
	// Revoke records why the credential stopped being accepted, in one
	// conditional write. It replaces no revocation but Outcome: when
	// another stands, it changes nothing and fails with an error wrapping
	// ErrTokenRevoked. It fails with ErrTokenUnknown when there is no
	// record.
	Revoke(ctx context.Context, hash string, why Revocation, at time.Time) error
	// ByEnvironment lists an environment's credentials of kind.
	ByEnvironment(ctx context.Context, envID string, kind Kind) ([]Record, error)
	// LiveAgent returns the hash of envID's live agent access token, or ""
	// when it has none.
	LiveAgent(ctx context.Context, envID string) (string, error)
	// ReplaceAgent creates r as its environment's live agent access token
	// and revokes previous, the live one LiveAgent returned or "", as
	// Replaced, all in one write. It fails with ErrConflict when the live
	// token is no longer previous, and with an error wrapping
	// ErrTokenRevoked when previous was revoked for another reason.
	ReplaceAgent(ctx context.Context, r Record, previous string, at time.Time) error
}

// The reasons a credential is refused.
var (
	// ErrTokenMalformed: not a token of the expected kind's format.
	ErrTokenMalformed = errors.New("creds: malformed token")
	// ErrTokenSignature: the signature doesn't verify against any
	// published key.
	ErrTokenSignature = errors.New("creds: token signature doesn't verify")
	// ErrTokenExpired: past its expiry.
	ErrTokenExpired = errors.New("creds: token expired")
	// ErrTokenUnknown: no record has its hash.
	ErrTokenUnknown = errors.New("creds: unknown token")
	// ErrTokenRevoked: revoked.
	ErrTokenRevoked = errors.New("creds: token revoked")
	// ErrTokenUsed: an acquisition token whose job was acquired.
	ErrTokenUsed = errors.New("creds: acquisition token already used")
	// ErrWrongJob: a job token presented for another job.
	ErrWrongJob = errors.New("creds: token is for another job")
	// ErrConflict: a concurrent write changed what the operation read.
	ErrConflict = errors.New("creds: concurrent change")
)

// Hash returns the hex SHA-256 of a token, the only form it is stored in
// (R27).
func Hash(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}
