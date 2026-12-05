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
	"unicode/utf8"

	"github.com/google/uuid"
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
// whose secrets it may read.
type Job struct {
	ID         string
	PipelineID string
	ClusterID  string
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

// Service is the secrets' use cases.
type Service struct {
	Values Values
	Jobs   Jobs
}

// Put stores value as key of scope, creating or replacing it.
func (s *Service) Put(ctx context.Context, scope Scope, key, value string) error {
	if err := writable(scope, key, value); err != nil {
		return err
	}
	return s.Values.Put(ctx, Name(scope, key), value)
}

// Create stores value as key of scope, or returns an error wrapping
// ErrExists when the key is set.
func (s *Service) Create(ctx context.Context, scope Scope, key, value string) error {
	if err := writable(scope, key, value); err != nil {
		return err
	}
	return s.Values.Create(ctx, Name(scope, key), value)
}

// Update replaces the value of key of scope, or returns an error wrapping
// ErrNotFound when the key isn't set.
func (s *Service) Update(ctx context.Context, scope Scope, key, value string) error {
	if err := writable(scope, key, value); err != nil {
		return err
	}
	name := Name(scope, key)
	if _, err := s.Values.Get(ctx, name); err != nil {
		return err
	}
	return s.Values.Put(ctx, name, value)
}

// Delete removes key from scope. Removing a key that isn't there
// succeeds.
func (s *Service) Delete(ctx context.Context, scope Scope, key string) error {
	if err := scoped(scope); err != nil {
		return err
	}
	if !Valid(key) {
		return fmt.Errorf("%w: key %q", ErrInvalid, key)
	}
	return s.Values.Delete(ctx, Name(scope, key))
}

// ForJob returns key's value for job pathJobID, read by a credential of
// job callerJobID: from the job's pipeline, or else from its cluster
// (docs/security.md "Secrets"). Anything the job may not read, or that
// isn't there, is ErrUnavailable.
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
	return Secret{}, ErrUnavailable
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
