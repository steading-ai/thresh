// Package apitoken issues, verifies, revokes and lists native API tokens
// (docs/security.md "Native API token", ADR 0006 "Scopes"). A token is
// `thr_` and an opaque body, stored only as its SHA-256 hash (R27), and
// carries one scope, optionally a set of pipelines, and optionally an
// expiry. It is a credential kind of its own: an agent, acquisition or
// job token never verifies here, and an API token never verifies at the
// agent edge.
package apitoken

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/steading-ai/workshop/idempotency"

	"github.com/steading-ai/thresh/internal/creds"
)

// Prefix begins every native API token.
const Prefix = "thr_"

// Kind is the credential kind of a native API token's record.
const Kind = "api"

// Scope is what a token may do. Each scope implies those before it.
type Scope int

// The scopes, from the narrowest. Their numbers are thresh.v1.Scope's.
const (
	Read    Scope = 1
	Submit  Scope = 2
	Operate Scope = 3
)

var scopeNames = map[Scope]string{Read: "read", Submit: "submit", Operate: "operate"}

func (s Scope) String() string {
	if n, ok := scopeNames[s]; ok {
		return n
	}
	return fmt.Sprintf("scope(%d)", int(s))
}

// Valid reports whether s is one of the scopes.
func (s Scope) Valid() bool { _, ok := scopeNames[s]; return ok }

// ParseScope returns the scope name names.
func ParseScope(name string) (Scope, error) {
	for s, n := range scopeNames {
		if n == name {
			return s, nil
		}
	}
	return 0, fmt.Errorf("%w: scope %q is not read, submit or operate", ErrInvalid, name)
}

// The errors Verify, Issue and Revoke return.
var (
	// ErrMalformed is a credential that isn't a native API token.
	ErrMalformed = errors.New("apitoken: not a native API token")
	// ErrUnknown is a token whose hash names no API token.
	ErrUnknown = errors.New("apitoken: unknown token")
	// ErrExpired is a token past its expiry.
	ErrExpired = errors.New("apitoken: token expired")
	// ErrRevoked is a revoked token.
	ErrRevoked = errors.New("apitoken: token revoked")
	// ErrNotFound is a token ID that names no token.
	ErrNotFound = errors.New("apitoken: no such token")
	// ErrInvalid is a token Issue refuses to describe.
	ErrInvalid = errors.New("apitoken: invalid token")
)

// Token describes a native API token: never the token itself.
type Token struct {
	ID          string
	Description string
	Scope       Scope
	// Pipelines are the slugs of the pipelines the token is restricted
	// to; empty allows every pipeline.
	Pipelines []string
	// ExpiresAt is when the token stops working; zero for never.
	ExpiresAt time.Time
	CreatedAt time.Time
	// RevokedAt is when the token was revoked; zero while it works.
	RevokedAt time.Time
}

// Allows reports whether the token's scope includes need.
func (t Token) Allows(need Scope) bool { return t.Scope >= need }

// AllowsPipeline reports whether the token reaches the builds of the
// pipeline slug names.
func (t Token) AllowsPipeline(slug string) bool {
	return len(t.Pipelines) == 0 || slices.Contains(t.Pipelines, slug)
}

// Receipt returns the idempotency receipt to commit with a write of t,
// or nil for none.
type Receipt func(t Token) (idempotency.Write, error)

// Store keeps tokens.
type Store interface {
	// Create stores t under hash, the hash of its bearer, with receipt
	// when it isn't nil, in one transaction.
	Create(ctx context.Context, t Token, hash string, receipt idempotency.Write) error
	// ByHash returns the token whose bearer hashes to hash, strongly
	// consistent, or ErrUnknown.
	ByHash(ctx context.Context, hash string) (Token, error)
	// Get returns token id, strongly consistent, or ErrNotFound.
	Get(ctx context.Context, id string) (Token, error)
	// Revoke records token id revoked at at, with receipt when it isn't
	// nil, in one transaction, or fails with ErrRevoked when it is
	// revoked already, writing nothing.
	Revoke(ctx context.Context, id string, at time.Time, receipt idempotency.Write) error
	// Commit writes receipt alone.
	Commit(ctx context.Context, receipt idempotency.Write) error
	// List returns up to limit tokens, newest first, starting after the
	// token ID after, or from the newest when after is empty, and the ID
	// to start the next page after, or "" at the end. Revoked tokens are
	// left out unless includeRevoked.
	List(ctx context.Context, includeRevoked bool, after string, limit int) ([]Token, string, error)
}

// Service issues, verifies and revokes native API tokens.
type Service struct {
	Store Store
	NewID func() string
	// Now is the clock; time.Now when nil.
	Now func() time.Time
}

// now is the clock to the millisecond, as the store keeps times.
func (s *Service) now() time.Time {
	at := time.Now()
	if s.Now != nil {
		at = s.Now()
	}
	return at.UTC().Truncate(time.Millisecond)
}

// Issue issues the token t describes, with a new ID and creation time,
// and returns it and its bearer, which nothing stores. An operate token
// may not be restricted to pipelines, and an expiry must be in the
// future.
func (s *Service) Issue(ctx context.Context, t Token, receipt Receipt) (Token, string, error) {
	now := s.now()
	switch {
	case !t.Scope.Valid():
		return Token{}, "", fmt.Errorf("%w: a token needs scope read, submit or operate", ErrInvalid)
	case t.Description == "":
		return Token{}, "", fmt.Errorf("%w: a token needs a description", ErrInvalid)
	case t.Scope == Operate && len(t.Pipelines) > 0:
		return Token{}, "", fmt.Errorf("%w: an operate token can't be restricted to pipelines", ErrInvalid)
	case !t.ExpiresAt.IsZero() && !t.ExpiresAt.After(now):
		return Token{}, "", fmt.Errorf("%w: the expiry is not in the future", ErrInvalid)
	case slices.Contains(t.Pipelines, ""):
		return Token{}, "", fmt.Errorf("%w: a pipeline slug is empty", ErrInvalid)
	}
	t.ID, t.CreatedAt, t.RevokedAt = s.NewID(), now, time.Time{}
	if !t.ExpiresAt.IsZero() {
		t.ExpiresAt = t.ExpiresAt.UTC().Truncate(time.Millisecond)
	}
	t.Pipelines = slices.Compact(slices.Sorted(slices.Values(t.Pipelines)))
	bearer, err := creds.Opaque(Prefix)
	if err != nil {
		return Token{}, "", err
	}
	w, err := write(receipt, t)
	if err != nil {
		return Token{}, "", err
	}
	if err := s.Store.Create(ctx, t, creds.Hash(bearer), w); err != nil {
		return Token{}, "", err
	}
	return t, bearer, nil
}

// Verify returns the token bearer is, when it is accepted: an API token
// that is known, unexpired and unrevoked. It reads the store on every
// call, so a revocation applies to the next request.
func (s *Service) Verify(ctx context.Context, bearer string) (Token, error) {
	if !creds.WellFormed(bearer, Prefix) {
		return Token{}, ErrMalformed
	}
	t, err := s.Store.ByHash(ctx, creds.Hash(bearer))
	switch {
	case err != nil:
		return Token{}, err
	case !t.RevokedAt.IsZero():
		return Token{}, ErrRevoked
	case !t.ExpiresAt.IsZero() && !s.now().Before(t.ExpiresAt):
		return Token{}, ErrExpired
	}
	return t, nil
}

// Revoke revokes token id and returns it. Revoking a revoked token
// changes nothing and returns it as it stands, as does losing a race with
// another revocation.
func (s *Service) Revoke(ctx context.Context, id string, receipt Receipt) (Token, error) {
	t, err := s.Store.Get(ctx, id)
	if err != nil {
		return Token{}, err
	}
	if t.RevokedAt.IsZero() {
		t.RevokedAt = s.now()
		w, err := write(receipt, t)
		if err != nil {
			return Token{}, err
		}
		err = s.Store.Revoke(ctx, id, t.RevokedAt, w)
		if !errors.Is(err, ErrRevoked) {
			return t, err
		}
		// Another revocation committed first: answer with it.
		if t, err = s.Store.Get(ctx, id); err != nil {
			return Token{}, err
		}
	}
	w, err := write(receipt, t)
	if err != nil || w == nil {
		return t, err
	}
	return t, s.Store.Commit(ctx, w)
}

// List returns a page of tokens, as Store.List does.
func (s *Service) List(ctx context.Context, includeRevoked bool, after string, limit int) ([]Token, string, error) {
	return s.Store.List(ctx, includeRevoked, after, limit)
}

func write(receipt Receipt, t Token) (idempotency.Write, error) {
	if receipt == nil {
		return nil, nil
	}
	return receipt(t)
}
