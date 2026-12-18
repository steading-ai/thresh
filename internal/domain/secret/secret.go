// Package secret implements secrets: values an operator stores for a
// cluster or a pipeline, which a job reads through secrets.get
// (docs/specs/012-secrets-oidc-repository-credentials.md). Where they are
// kept and who may read them is docs/security.md "Secrets"; the key rules
// and the answers are docs/compatibility/decisions.md, Q-012-01 to
// Q-012-03.
package secret

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/steading-ai/workshop/idempotency"
)

var (
	// ErrUnavailable means the job may not read the key, or there is no such
	// key or job. The cases are answered alike, so a job can't learn which
	// keys exist where it may not read.
	ErrUnavailable = errors.New("secret: not found or access denied")
	// ErrInvalid means a key or value an operator gave breaks a limit.
	ErrInvalid = errors.New("secret: invalid key or value")
	// ErrNotFound means the store or the job store has no such item.
	ErrNotFound = errors.New("secret: not found")
	// ErrExists means Create found the key already set.
	ErrExists = errors.New("secret: already exists")
)

// MaxValue is the most bytes a value takes: what a standard Parameter
// Store parameter holds
// (https://docs.aws.amazon.com/systems-manager/latest/userguide/parameter-store-advanced-parameters.html),
// below the 32 KB Buildkite documents (docs/compatibility/decisions.md,
// Q-012-01).
const MaxValue = 4096

// keyPattern is a key as Buildkite documents it: letters, digits and
// underscores, at most 255 of them.
var keyPattern = regexp.MustCompile(`^[A-Za-z0-9_]{1,255}$`)

// Kind is what a secret belongs to.
type Kind string

// The kinds.
const (
	Cluster  Kind = "cluster"
	Pipeline Kind = "pipeline"
)

// Scope is the cluster or pipeline a secret belongs to, by ID.
type Scope struct {
	Kind Kind
	ID   string
}

// Canonical is key as it is stored and looked up: upper case, so keys
// match without regard to case.
func Canonical(key string) string { return strings.ToUpper(key) }

// Name is the SSM parameter that holds key's value in scope: the
// secret's reference to its encrypted value (docs/security.md "Secrets").
func Name(scope Scope, key string) string {
	return "/thresh/secrets/" + string(scope.Kind) + "/" + scope.ID + "/" + Canonical(key)
}

// Valid reports whether key is a key a secret may have: Buildkite's
// characters and length, and not starting with buildkite or bk in any
// case, which Buildkite reserves.
func Valid(key string) bool {
	lower := strings.ToLower(key)
	return keyPattern.MatchString(key) && !strings.HasPrefix(lower, "buildkite") && !strings.HasPrefix(lower, "bk")
}

// Values keeps secret values by name: adapters/secrets on SSM Parameter
// Store.
type Values interface {
	// Get returns name's value, or an error wrapping ErrNotFound.
	Get(ctx context.Context, name string) (string, error)
	// Put stores value as name, replacing any value it had.
	Put(ctx context.Context, name, value string) error
	// Create stores value as name, or returns an error wrapping ErrExists
	// when name has a value.
	Create(ctx context.Context, name, value string) error
	// Delete removes name; removing a name that isn't there succeeds.
	Delete(ctx context.Context, name string) error
}

// Job is what a read needs of the job: the pipeline and the cluster
// whose secrets it may read, and its pipeline's repository.
type Job struct {
	ID         string
	PipelineID string
	ClusterID  string
	Repository string
}

// GitHubToken is the key a job reads a token for its pipeline's GitHub
// repository by, when neither its pipeline nor its cluster stores a
// secret of that name (docs/webhooks.md, "Private repositories").
const GitHubToken = "GITHUB_TOKEN"

// RepoTokens mints tokens that read one GitHub repository: the github
// adapter's App.
type RepoTokens interface {
	// ContentsToken returns a token that reads owner/name's contents and
	// nothing else, or an error wrapping ErrUnavailable when it can't
	// mint one for that repository.
	ContentsToken(ctx context.Context, owner, name string) (string, error)
}

// githubRepo matches a repository URL on github.com, over HTTPS, SSH or
// scp-like SSH, with or without .git.
var githubRepo = regexp.MustCompile(`^(?i:https://github\.com/|ssh://git@github\.com/|git@github\.com:)([A-Za-z0-9-]+)/([A-Za-z0-9._-]+?)(?:\.git)?/?$`)

// GitHubRepo returns the owner and name of a repository URL on
// github.com, or false for any other.
func GitHubRepo(url string) (owner, name string, ok bool) {
	m := githubRepo.FindStringSubmatch(url)
	if m == nil || m[2] == "." || m[2] == ".." {
		return "", "", false
	}
	return m[1], m[2], true
}

// Jobs reads jobs: items.Secrets.
type Jobs interface {
	// Job returns the job, or an error wrapping ErrNotFound.
	Job(ctx context.Context, id string) (Job, error)
}

// Secret is a value a job read.
type Secret struct {
	// Key is the key as the job asked for it.
	Key   string
	Value string
	// UUID identifies the stored secret: the name-based UUID of its
	// parameter, the same for every read of one key in one scope.
	UUID string
}

// Info is a secret without its value: its scope, its key as it is
// stored (Canonical), when it was created, and when its value was last
// written, zero while a write that began hasn't finished.
type Info struct {
	Scope                Scope
	Key                  string
	CreatedAt, UpdatedAt time.Time
}

// Meta keeps a record of each secret, without its value, which lists a
// scope's keys: items.Secrets. A write records the secret before it
// writes the value, and removes the record after it removes the value,
// so a value is never readable without a record that lists it.
type Meta interface {
	// Info returns key of scope's record, or an error wrapping
	// ErrNotFound.
	Info(ctx context.Context, scope Scope, key string) (Info, error)
	// List returns scope's records, by key.
	List(ctx context.Context, scope Scope) ([]Info, error)
	// Begin records key of scope, created at, before its value is
	// written. With create, a record whose value was written refuses it
	// with an error wrapping ErrExists, and one whose write never finished
	// is begun again.
	Begin(ctx context.Context, scope Scope, key string, at time.Time, create bool) error
	// Written records info's value written at info.UpdatedAt, with receipt
	// when it isn't nil.
	Written(ctx context.Context, info Info, receipt idempotency.Write) error
	// Remove deletes key of scope's record with receipt when it isn't nil,
	// or returns an error wrapping ErrNotFound when there is none.
	Remove(ctx context.Context, scope Scope, key string, receipt idempotency.Write) error
}

// Service is the secrets' use cases. A read through ForJob needs Values
// and Jobs; the others need Values and Meta.
type Service struct {
	Values Values
	Jobs   Jobs
	Meta   Meta
	// RepoTokens, when set, mints GitHubToken for a job whose pipeline
	// stores none.
	RepoTokens RepoTokens
	// Now is the clock; time.Now when nil.
	Now func() time.Time
}

// now is the clock, to the millisecond a record keeps, so a write
// answers the times a later read does.
func (s *Service) now() time.Time {
	now := time.Now
	if s.Now != nil {
		now = s.Now
	}
	return now().UTC().Truncate(time.Millisecond)
}

// Put stores value as key of scope, creating or replacing it.
func (s *Service) Put(ctx context.Context, scope Scope, key, value string) error {
	if err := writable(scope, key, value); err != nil {
		return err
	}
	at := s.now()
	if err := s.Meta.Begin(ctx, scope, Canonical(key), at, false); err != nil {
		return err
	}
	if err := s.Values.Put(ctx, Name(scope, key), value); err != nil {
		return err
	}
	return s.finish(ctx, Info{Scope: scope, Key: Canonical(key), UpdatedAt: at}, nil)
}

// Create stores value as key of scope, or returns an error wrapping
// ErrExists when the key is recorded or has a value. The value is
// created, never replaced, so of two concurrent creates one is refused,
// and a value whose record is unfinished or missing is kept and listed
// for Update to replace. rcpt's receipt for the secret created is
// committed with its record's last write.
func (s *Service) Create(ctx context.Context, scope Scope, key, value string, rcpt func(Info) (idempotency.Write, error)) (Info, error) {
	if err := writable(scope, key, value); err != nil {
		return Info{}, err
	}
	at := s.now()
	info := Info{Scope: scope, Key: Canonical(key), CreatedAt: at, UpdatedAt: at}
	if err := s.Meta.Begin(ctx, scope, info.Key, at, true); err != nil {
		return Info{}, err
	}
	if err := s.Values.Create(ctx, Name(scope, key), value); err != nil {
		return Info{}, err
	}
	return info, s.written(ctx, info, rcpt)
}

// Update replaces the value of key of scope, or returns an error wrapping
// ErrNotFound when the key has no record. rcpt's receipt for the secret
// updated is committed with its record's write.
func (s *Service) Update(ctx context.Context, scope Scope, key, value string, rcpt func(Info) (idempotency.Write, error)) (Info, error) {
	if err := writable(scope, key, value); err != nil {
		return Info{}, err
	}
	info, err := s.Meta.Info(ctx, scope, Canonical(key))
	if err != nil {
		return Info{}, err
	}
	if err := s.Values.Put(ctx, Name(scope, key), value); err != nil {
		return Info{}, err
	}
	info.UpdatedAt = s.now()
	return info, s.written(ctx, info, rcpt)
}

func (s *Service) written(ctx context.Context, info Info, rcpt func(Info) (idempotency.Write, error)) error {
	var w idempotency.Write
	if rcpt != nil {
		var err error
		if w, err = rcpt(info); err != nil {
			return err
		}
	}
	return s.finish(ctx, info, w)
}

// finish records info's value written. A record a concurrent Delete
// removed after the value was written leaves a value no list shows, so
// finish removes it and answers ErrNotFound: of the two outcomes a race
// can leave, a listed key without a value is the safe one.
func (s *Service) finish(ctx context.Context, info Info, w idempotency.Write) error {
	err := s.Meta.Written(ctx, info, w)
	if !errors.Is(err, ErrNotFound) {
		return err
	}
	if derr := s.Values.Delete(ctx, Name(info.Scope, info.Key)); derr != nil {
		return errors.Join(err, derr)
	}
	return err
}

// Delete removes key from scope, its value and then its record, with
// rcpt's receipt. A key with no record answers an error wrapping
// ErrNotFound, once any value it has is removed.
func (s *Service) Delete(ctx context.Context, scope Scope, key string, rcpt func() (idempotency.Write, error)) error {
	if err := scoped(scope); err != nil {
		return err
	}
	if !Valid(key) {
		return fmt.Errorf("%w: key %q", ErrInvalid, key)
	}
	_, infoErr := s.Meta.Info(ctx, scope, Canonical(key))
	if infoErr != nil && !errors.Is(infoErr, ErrNotFound) {
		return infoErr
	}
	if err := s.Values.Delete(ctx, Name(scope, key)); err != nil {
		return err
	}
	if infoErr != nil {
		return infoErr
	}
	var w idempotency.Write
	if rcpt != nil {
		var err error
		if w, err = rcpt(); err != nil {
			return err
		}
	}
	return s.Meta.Remove(ctx, scope, Canonical(key), w)
}

// Get returns key of scope's record, never its value.
func (s *Service) Get(ctx context.Context, scope Scope, key string) (Info, error) {
	if err := scoped(scope); err != nil {
		return Info{}, err
	}
	if !Valid(key) {
		return Info{}, fmt.Errorf("%w: key %q", ErrInvalid, key)
	}
	return s.Meta.Info(ctx, scope, Canonical(key))
}

// List returns scope's records, by key, never their values.
func (s *Service) List(ctx context.Context, scope Scope) ([]Info, error) {
	if err := scoped(scope); err != nil {
		return nil, err
	}
	return s.Meta.List(ctx, scope)
}

// ForJob returns key's value for job pathJobID, read by a credential of
// job callerJobID: from the job's pipeline, or else from its cluster
// (docs/security.md "Secrets"), or else, for GitHubToken, a token
// RepoTokens mints for the pipeline's repository on github.com. Anything
// the job may not read, or that isn't there, is ErrUnavailable.
func (s *Service) ForJob(ctx context.Context, callerJobID, pathJobID, key string) (Secret, error) {
	if callerJobID != pathJobID || !Valid(key) {
		return Secret{}, ErrUnavailable
	}
	j, err := s.Jobs.Job(ctx, pathJobID)
	if errors.Is(err, ErrNotFound) {
		return Secret{}, ErrUnavailable
	}
	if err != nil {
		return Secret{}, err
	}
	for _, scope := range []Scope{{Pipeline, j.PipelineID}, {Cluster, j.ClusterID}} {
		if scope.ID == "" {
			continue
		}
		name := Name(scope, key)
		v, err := s.Values.Get(ctx, name)
		if errors.Is(err, ErrNotFound) {
			continue
		}
		if err != nil {
			return Secret{}, err
		}
		return Secret{Key: key, Value: v, UUID: uuid.NewSHA1(uuid.NameSpaceURL, []byte(name)).String()}, nil
	}
	if Canonical(key) != GitHubToken || s.RepoTokens == nil {
		return Secret{}, ErrUnavailable
	}
	owner, repo, ok := GitHubRepo(j.Repository)
	if !ok {
		return Secret{}, ErrUnavailable
	}
	v, err := s.RepoTokens.ContentsToken(ctx, owner, repo)
	if err != nil {
		return Secret{}, err
	}
	return Secret{Key: key, Value: v, UUID: uuid.NewSHA1(uuid.NameSpaceURL, []byte("https://github.com/"+owner+"/"+repo)).String()}, nil
}

// writable checks what Put stores. Error messages never carry the value.
func writable(scope Scope, key, value string) error {
	if err := scoped(scope); err != nil {
		return err
	}
	switch {
	case !Valid(key):
		return fmt.Errorf("%w: key %q: letters, digits and underscores, at most 255, not starting with buildkite or bk", ErrInvalid, key)
	case value == "":
		return fmt.Errorf("%w: key %q has an empty value", ErrInvalid, key)
	case len(value) > MaxValue:
		return fmt.Errorf("%w: key %q has a value of %d bytes, over %d", ErrInvalid, key, len(value), MaxValue)
	case !utf8.ValidString(value):
		return fmt.Errorf("%w: key %q has a value that isn't UTF-8", ErrInvalid, key)
	}
	return nil
}

func scoped(scope Scope) error {
	if (scope.Kind != Cluster && scope.Kind != Pipeline) || scope.ID == "" || strings.Contains(scope.ID, "/") {
		return fmt.Errorf("%w: scope %q %q", ErrInvalid, scope.Kind, scope.ID)
	}
	return nil
}
