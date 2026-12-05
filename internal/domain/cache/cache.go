// Package cache implements the cache registry the agent's `cache save`,
// `cache restore` and `cache exec` call (docs/specs/013-cache.md). The
// agent moves the archives itself, to a store it reaches with the job's
// workload identity, and the registry records which archive an address
// holds. The semantics are docs/compatibility/decisions.md's Q-013-03 to
// Q-013-11, and what a job reaches is docs/security.md "Isolation" item 4:
// its own pipeline's entries in its cluster's registry.
package cache

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"time"

	"github.com/steading-ai/thresh/internal/domain/ids"
)

var (
	// ErrRegistryNotFound means the request names no registry of the
	// caller's cluster.
	ErrRegistryNotFound = errors.New("cache: no such registry")
	// ErrEntryNotFound means a miss: no committed, unexpired entry the
	// caller may read at the address.
	ErrEntryNotFound = errors.New("cache: no such entry")
	// ErrUploadNotFound means a commit names no upload the caller made, or
	// one past its lifetime.
	ErrUploadNotFound = errors.New("cache: no such upload")
	// ErrInvalid means a request that breaks a limit or a wire rule.
	ErrInvalid = errors.New("cache: invalid request")
	// ErrNotFound means the store has no such item.
	ErrNotFound = errors.New("cache: not found")
	// ErrConflict means a conditional write lost to another write.
	ErrConflict = errors.New("cache: changed by another write")
)

// The registry's names and limits (docs/compatibility/decisions.md,
// Q-013-03 to Q-013-06).
const (
	// DefaultSlug is the slug the agent sends for its cluster's default
	// registry.
	DefaultSlug = "~"
	// DefaultName is the default registry's name, which a request may also
	// use as its slug. A cluster has only its default registry.
	DefaultName = "default"
	// StoreAgentManaged is the only store a registry has: the agent moves
	// the archives itself.
	StoreAgentManaged = "agent_managed"
	// DefaultRetention is how long an entry lives past its commit or its
	// last confirm when Service.Retention is zero.
	DefaultRetention = 7 * 24 * time.Hour
	// UploadLifetime is how long a created entry waits for its commit.
	UploadLifetime = 24 * time.Hour
	// MaxPaths is the most target paths an address takes.
	MaxPaths = 64
	// MaxParts is the most parts a cache key takes.
	MaxParts = 32
	// MaxValue is the most bytes a target path or a key part takes.
	MaxValue = 1024
	// MaxCandidates is the most entries one fallback attempt reads; a
	// search that would read more stops and reports its budget exhausted.
	MaxCandidates = 1000
)

// sha256Hex is a lowercase hex SHA-256 digest.
var sha256Hex = regexp.MustCompile(`^[0-9a-f]{64}$`)

// KeyPart is one part of a cache key.
type KeyPart struct {
	Value     string
	Mandatory bool
}

// Address is where an entry lives within a scope: its target paths, a
// set kept sorted, and its key. Two addresses are one when their paths
// and their key parts' values are; the mandatory flags aren't compared
// (Q-013-11).
type Address struct {
	Paths []string
	Key   []KeyPart
}

// Values is the key's values in order.
func (a Address) Values() []string {
	out := make([]string, len(a.Key))
	for i, p := range a.Key {
		out[i] = p.Value
	}
	return out
}

// Same reports whether a and b are one address.
func (a Address) Same(b Address) bool {
	return slices.Equal(a.Paths, b.Paths) && slices.Equal(a.Values(), b.Values())
}

// mandatory is how many leading parts must match for a hit: up to and
// including the last mandatory part, at least one.
func (a Address) mandatory() int {
	n := 1
	for i, p := range a.Key {
		if p.Mandatory {
			n = i + 1
		}
	}
	return n
}

// check validates a and returns it with its paths sorted and unique.
func (a Address) check() (Address, error) {
	if len(a.Paths) == 0 || len(a.Paths) > MaxPaths {
		return a, fmt.Errorf("%w: %d target paths, want 1 to %d", ErrInvalid, len(a.Paths), MaxPaths)
	}
	if len(a.Key) == 0 || len(a.Key) > MaxParts {
		return a, fmt.Errorf("%w: %d key parts, want 1 to %d", ErrInvalid, len(a.Key), MaxParts)
	}
	for _, p := range a.Paths {
		if p == "" || len(p) > MaxValue {
			return a, fmt.Errorf("%w: a target path of %d bytes, want 1 to %d", ErrInvalid, len(p), MaxValue)
		}
	}
	for _, p := range a.Key {
		if len(p.Value) > MaxValue {
			return a, fmt.Errorf("%w: a key part of %d bytes, over %d", ErrInvalid, len(p.Value), MaxValue)
		}
	}
	paths := slices.Clone(a.Paths)
	slices.Sort(paths)
	return Address{Paths: slices.Compact(paths), Key: slices.Clone(a.Key)}, nil
}

// Blob is the archive an entry names, by the digest that is also its
// object name in the store.
type Blob struct {
	Algorithm   string
	Digest      string
	FileSize    int64
	Compression string
}

// Scope is the entries one job reaches: its pipeline's, in its cluster's
// default registry.
type Scope struct {
	ClusterID    string
	Registry     string
	PipelineID   string
	PipelineSlug string
}

// Same reports whether s and o are one scope; a pipeline's slug may
// change, its ID doesn't.
func (s Scope) Same(o Scope) bool {
	return s.ClusterID == o.ClusterID && s.Registry == o.Registry && s.PipelineID == o.PipelineID
}

// Entry is a committed entry.
type Entry struct {
	Scope
	Address
	Blob
	Platform    string
	UploadID    string
	CommittedAt time.Time
	ExpiresAt   time.Time
}

// Upload is a created entry waiting for its commit, then the record that
// it was committed, kept until ExpiresAt so a repeated commit succeeds.
type Upload struct {
	ID string
	Scope
	Address
	Blob
	Platform  string
	CreatedAt time.Time
	ExpiresAt time.Time
	Committed bool
}

// Job is what the use cases read of the caller's job.
type Job struct {
	ID           string
	PipelineID   string
	PipelineSlug string
	ClusterID    string
}

// Store keeps the registry: items.Caches.
type Store interface {
	// Job returns the job, or an error wrapping ErrNotFound.
	Job(ctx context.Context, id string) (Job, error)
	// Entry returns the entry at a in s, expired or not, or an error
	// wrapping ErrNotFound.
	Entry(ctx context.Context, s Scope, a Address) (Entry, error)
	// Prefix returns up to limit entries in s unexpired at at, whose
	// paths are paths and whose key starts with values, and whether there
	// are more. Expired entries don't count toward limit.
	Prefix(ctx context.Context, s Scope, paths, values []string, at time.Time, limit int) ([]Entry, bool, error)
	// PutUpload stores a new upload.
	PutUpload(ctx context.Context, u Upload) error
	// Upload returns the upload id names, or an error wrapping ErrNotFound.
	Upload(ctx context.Context, id string) (Upload, error)
	// Commit stores e in place of whatever entry its address holds and
	// marks u committed, or fails wrapping ErrConflict when u is already
	// committed or gone.
	Commit(ctx context.Context, u Upload, e Entry) error
	// Delete removes the entry at a in s, when uploadID is empty or is
	// the entry's, and reports whether it did.
	Delete(ctx context.Context, s Scope, a Address, uploadID string) (bool, error)
	// Refresh sets the entry's expiry, when uploadID is empty or is the
	// entry's, and reports whether it did.
	Refresh(ctx context.Context, s Scope, a Address, uploadID string, expires time.Time) (bool, error)
}

// Registry is a registry as cache.registry.get answers it.
type Registry struct {
	UUID  string
	Name  string
	Store string
}

// Service is the registry's use cases. Every one takes the caller's job,
// which a job token names, and derives the scope from it.
type Service struct {
	Store Store
	// Retention is how long an entry lives past its commit or its last
	// confirm; DefaultRetention when zero.
	Retention time.Duration
	// Now is the clock; time.Now when nil.
	Now func() time.Time
}

func (s *Service) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

// RetentionDays is the entries' retention in whole days, which create and
// retrieve answer.
func (s *Service) RetentionDays() int64 {
	r := s.Retention
	if r <= 0 {
		r = DefaultRetention
	}
	return int64(r / (24 * time.Hour))
}

func (s *Service) retention() time.Duration {
	if s.Retention <= 0 {
		return DefaultRetention
	}
	return s.Retention
}

// scope resolves slug for jobID's job: its cluster's default registry,
// scoped to its pipeline.
func (s *Service) scope(ctx context.Context, jobID, slug string) (Scope, error) {
	if slug != DefaultSlug && slug != DefaultName {
		return Scope{}, fmt.Errorf("%w: %q", ErrRegistryNotFound, slug)
	}
	j, err := s.Store.Job(ctx, jobID)
	if errors.Is(err, ErrNotFound) {
		return Scope{}, fmt.Errorf("%w: job %s: %w", ErrRegistryNotFound, jobID, err)
	}
	if err != nil {
		return Scope{}, err
	}
	if j.ClusterID == "" || j.PipelineID == "" {
		return Scope{}, fmt.Errorf("%w: job %s has no cluster or pipeline", ErrRegistryNotFound, jobID)
	}
	return Scope{ClusterID: j.ClusterID, Registry: DefaultName, PipelineID: j.PipelineID, PipelineSlug: j.PipelineSlug}, nil
}

// Registry answers cache.registry.get.
func (s *Service) Registry(ctx context.Context, jobID, slug string) (Registry, error) {
	sc, err := s.scope(ctx, jobID, slug)
	if err != nil {
		return Registry{}, err
	}
	return Registry{UUID: sc.ClusterID + "/" + sc.Registry, Name: sc.Registry, Store: StoreAgentManaged}, nil
}

// live returns the entry at a in sc while it is unexpired, or
// ErrEntryNotFound.
func (s *Service) live(ctx context.Context, sc Scope, a Address) (Entry, error) {
	e, err := s.Store.Entry(ctx, sc, a)
	if errors.Is(err, ErrNotFound) {
		return Entry{}, fmt.Errorf("%w: %w", ErrEntryNotFound, err)
	}
	if err != nil {
		return Entry{}, err
	}
	if !s.now().Before(e.ExpiresAt) {
		return Entry{}, fmt.Errorf("%w: expired at %s", ErrEntryNotFound, e.ExpiresAt)
	}
	return e, nil
}

// Peek answers cache.entry.peek: the committed entry at exactly a, the
// mandatory flags aside (Q-013-08).
func (s *Service) Peek(ctx context.Context, jobID, slug string, a Address) (Entry, error) {
	sc, err := s.scope(ctx, jobID, slug)
	if err != nil {
		return Entry{}, err
	}
	if a, err = a.check(); err != nil {
		return Entry{}, err
	}
	return s.live(ctx, sc, a)
}

// Create is a cache.entry.create request.
type Create struct {
	Address
	Blobs    []Blob
	Platform string
}

// Create answers cache.entry.create: a new upload, which a commit makes
// the address's entry. Each call makes a new one, so a retried create is
// safe (Q-013-10).
func (s *Service) Create(ctx context.Context, jobID, slug string, r Create) (Upload, error) {
	sc, err := s.scope(ctx, jobID, slug)
	if err != nil {
		return Upload{}, err
	}
	a, err := r.check()
	if err != nil {
		return Upload{}, err
	}
	if len(r.Blobs) != 1 {
		return Upload{}, fmt.Errorf("%w: %d blobs, want 1", ErrInvalid, len(r.Blobs))
	}
	b := r.Blobs[0]
	if b.Algorithm != "sha256" || !sha256Hex.MatchString(b.Digest) {
		return Upload{}, fmt.Errorf("%w: digest %s:%q, want sha256 and 64 lowercase hex digits", ErrInvalid, b.Algorithm, b.Digest)
	}
	if b.FileSize < 0 || len(b.Compression) > MaxValue || len(r.Platform) > MaxValue {
		return Upload{}, fmt.Errorf("%w: a blob of %d bytes, or a compression or platform over %d bytes", ErrInvalid, b.FileSize, MaxValue)
	}
	now := s.now()
	u := Upload{
		ID: ids.ULID(now), Scope: sc, Address: a, Blob: b, Platform: r.Platform,
		CreatedAt: now, ExpiresAt: now.Add(UploadLifetime),
	}
	if err := s.Store.PutUpload(ctx, u); err != nil {
		return Upload{}, err
	}
	return u, nil
}

// Commit answers cache.entry.commit: the upload's entry replaces whatever
// its address held, last write winning. A repeated commit of a committed
// upload succeeds and changes nothing (Q-013-10).
func (s *Service) Commit(ctx context.Context, jobID, slug, uploadID string) error {
	sc, err := s.scope(ctx, jobID, slug)
	if err != nil {
		return err
	}
	u, err := s.Store.Upload(ctx, uploadID)
	if errors.Is(err, ErrNotFound) {
		return fmt.Errorf("%w: %q", ErrUploadNotFound, uploadID)
	}
	if err != nil {
		return err
	}
	now := s.now()
	// Another pipeline's upload is answered as one that doesn't exist.
	if !u.Scope.Same(sc) || !now.Before(u.ExpiresAt) {
		return fmt.Errorf("%w: %q", ErrUploadNotFound, uploadID)
	}
	if u.Committed {
		return nil
	}
	e := Entry{
		Scope: sc, Address: u.Address, Blob: u.Blob, Platform: u.Platform, UploadID: u.ID,
		CommittedAt: now, ExpiresAt: now.Add(s.retention()),
	}
	err = s.Store.Commit(ctx, u, e)
	if !errors.Is(err, ErrConflict) {
		return err
	}
	// The upload was committed since it was read, by a concurrent commit
	// that wrote this entry, or it is gone.
	u, err = s.Store.Upload(ctx, uploadID)
	if errors.Is(err, ErrNotFound) {
		return fmt.Errorf("%w: %q", ErrUploadNotFound, uploadID)
	}
	if err != nil {
		return err
	}
	if !u.Committed {
		return fmt.Errorf("%w: upload %q is uncommitted after a lost condition", ErrConflict, uploadID)
	}
	return nil
}

// Outcome is how one attempt of a retrieve's search ended.
type Outcome string

// The outcomes.
const (
	OutcomeMiss Outcome = "miss"
	OutcomeHit  Outcome = "hit"
)

// Attempt is one lookup a retrieve made.
type Attempt struct {
	Values  []string
	Outcome Outcome
}

// Search is what a retrieve tried, for the agent to show.
type Search struct {
	Values          []string
	Scope           Scope
	Attempts        []Attempt
	BudgetExhausted bool
}

// Hit is a retrieve's entry.
type Hit struct {
	Entry
	// Fallback is set when the entry's key isn't the requested one.
	Fallback bool
}

// Retrieve answers cache.entry.retrieve: the entry at a, or else the most
// recently committed one whose paths are a's and whose key starts with
// the longest prefix of a's that keeps every mandatory part, trying each
// prefix from the longest (Q-013-06). A miss returns ErrEntryNotFound
// with the search, which a hit returns too.
func (s *Service) Retrieve(ctx context.Context, jobID, slug string, a Address) (Hit, Search, error) {
	sc, err := s.scope(ctx, jobID, slug)
	if err != nil {
		return Hit{}, Search{}, err
	}
	if a, err = a.check(); err != nil {
		return Hit{}, Search{}, err
	}
	values := a.Values()
	search := Search{Values: values, Scope: sc}
	e, err := s.live(ctx, sc, a)
	switch {
	case err == nil:
		search.Attempts = append(search.Attempts, Attempt{Values: values, Outcome: OutcomeHit})
		return Hit{Entry: e}, search, nil
	case !errors.Is(err, ErrEntryNotFound):
		return Hit{}, search, err
	}
	search.Attempts = append(search.Attempts, Attempt{Values: values, Outcome: OutcomeMiss})
	now := s.now()
	for n := len(values) - 1; n >= a.mandatory(); n-- {
		es, more, err := s.Store.Prefix(ctx, sc, a.Paths, values[:n], now, MaxCandidates)
		if err != nil {
			return Hit{}, search, err
		}
		if more {
			// The entries read are a slice in key order, not by commit
			// time, so the most recent may be among those unread.
			search.BudgetExhausted = true
			search.Attempts = append(search.Attempts, Attempt{Values: values[:n], Outcome: OutcomeMiss})
			break
		}
		var best Entry
		for _, e := range es {
			// Of entries committed at once, the greater upload ID, so the
			// answer doesn't depend on the order they were read in.
			if e.CommittedAt.After(best.CommittedAt) || e.CommittedAt.Equal(best.CommittedAt) && e.UploadID > best.UploadID {
				best = e
			}
		}
		if best.UploadID != "" {
			search.Attempts = append(search.Attempts, Attempt{Values: values[:n], Outcome: OutcomeHit})
			return Hit{Entry: best, Fallback: true}, search, nil
		}
		search.Attempts = append(search.Attempts, Attempt{Values: values[:n], Outcome: OutcomeMiss})
	}
	return Hit{}, search, fmt.Errorf("%w: %d attempts", ErrEntryNotFound, len(search.Attempts))
}

// Expire answers cache.entry.expire: it removes the entry at a, when
// uploadID is empty or is the entry's, and reports whether it did.
// Expiring an entry that is gone or was saved again since succeeds with
// false.
func (s *Service) Expire(ctx context.Context, jobID, slug string, a Address, uploadID string) (bool, error) {
	sc, err := s.scope(ctx, jobID, slug)
	if err != nil {
		return false, err
	}
	if a, err = a.check(); err != nil {
		return false, err
	}
	return s.Store.Delete(ctx, sc, a, uploadID)
}

// Confirm answers cache.entry.confirm: the entry at a lives Retention
// from now, when uploadID is empty or is the entry's. Confirming an
// entry that is gone or was saved again since succeeds and changes
// nothing.
func (s *Service) Confirm(ctx context.Context, jobID, slug string, a Address, uploadID string) error {
	sc, err := s.scope(ctx, jobID, slug)
	if err != nil {
		return err
	}
	if a, err = a.check(); err != nil {
		return err
	}
	if _, err := s.live(ctx, sc, a); errors.Is(err, ErrEntryNotFound) {
		return nil
	} else if err != nil {
		return err
	}
	_, err = s.Store.Refresh(ctx, sc, a, uploadID, s.now().Add(s.retention()))
	return err
}
