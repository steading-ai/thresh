package items

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	"github.com/steading-ai/workshop/idempotency"

	"github.com/steading-ai/thresh/internal/domain/secret"
	"github.com/steading-ai/thresh/internal/store"
)

// Secrets implements secret.Jobs and secret.Meta on the table.
type Secrets struct {
	Table *store.Table
}

var (
	_ secret.Jobs = Secrets{}
	_ secret.Meta = Secrets{}
)

// SecretRecord is a secret's record, never its value:
// `SECRET#<kind>#<scopeID>` / `KEY#<key>`, Name being the key. Written says its value was
// written since the record was begun.
type SecretRecord struct {
	Kind      secret.Kind `dynamodbav:"kind"`
	ScopeID   string      `dynamodbav:"scope_id"`
	Name      string      `dynamodbav:"key"`
	Written   bool        `dynamodbav:"written"`
	CreatedAt string      `dynamodbav:"created_at"`
	UpdatedAt string      `dynamodbav:"updated_at,omitempty"`
}

// SecretPartition is the partition of scope's secret records.
func SecretPartition(scope secret.Scope) string {
	return "SECRET#" + string(scope.Kind) + "#" + scope.ID
}

// SecretKey is the key of key of scope's record.
func SecretKey(scope secret.Scope, key string) store.Key {
	return store.Key{PK: SecretPartition(scope), SK: "KEY#" + key}
}

// Key implements Keyed.
func (r SecretRecord) Key() store.Key {
	return SecretKey(secret.Scope{Kind: r.Kind, ID: r.ScopeID}, r.Name)
}

func (r SecretRecord) info() (secret.Info, error) {
	created, err := parseTime(r.CreatedAt)
	if err != nil {
		return secret.Info{}, err
	}
	updated, err := parseTime(r.UpdatedAt)
	if err != nil {
		return secret.Info{}, err
	}
	return secret.Info{Scope: secret.Scope{Kind: r.Kind, ID: r.ScopeID}, Key: r.Name, CreatedAt: created, UpdatedAt: updated}, nil
}

// Info implements secret.Meta, with a strongly consistent read.
func (s Secrets) Info(ctx context.Context, scope secret.Scope, key string) (secret.Info, error) {
	it, err := s.Table.Get(ctx, SecretKey(scope, key), true)
	if errors.Is(err, store.ErrNotFound) {
		return secret.Info{}, fmt.Errorf("items: secret %s: %w", key, secret.ErrNotFound)
	}
	if err != nil {
		return secret.Info{}, err
	}
	r, err := Decode[SecretRecord](it)
	if err != nil {
		return secret.Info{}, err
	}
	return r.info()
}

// List implements secret.Meta, with a strongly consistent read.
func (s Secrets) List(ctx context.Context, scope secret.Scope) ([]secret.Info, error) {
	its, err := s.Table.Range(ctx, SecretPartition(scope), "KEY#")
	if err != nil {
		return nil, err
	}
	out := make([]secret.Info, 0, len(its))
	for _, it := range its {
		r, err := Decode[SecretRecord](it)
		if err != nil {
			return nil, err
		}
		i, err := r.info()
		if err != nil {
			return nil, err
		}
		out = append(out, i)
	}
	return out, nil
}

// Begin implements secret.Meta.
func (s Secrets) Begin(ctx context.Context, scope secret.Scope, key string, at time.Time, create bool) error {
	if create {
		it, err := Encode(SecretRecord{Kind: scope.Kind, ScopeID: scope.ID, Name: key, CreatedAt: Time(at)})
		if err != nil {
			return err
		}
		err = s.Table.Write(ctx, new(store.Tx).Put(it,
			expression.AttributeNotExists(expression.Name("pk")).Or(expression.Name("written").Equal(expression.Value(false)))))
		if i, _ := cancelled(err); i == 0 {
			return fmt.Errorf("items: secret %s: %w", key, secret.ErrExists)
		}
		return err
	}
	created, written := expression.Name("created_at"), expression.Name("written")
	return s.Table.Write(ctx, new(store.Tx).Update(SecretKey(scope, key),
		expression.Set(expression.Name("kind"), expression.Value(scope.Kind)).
			Set(expression.Name("scope_id"), expression.Value(scope.ID)).
			Set(expression.Name("key"), expression.Value(key)).
			Set(created, expression.IfNotExists(created, expression.Value(Time(at)))).
			Set(written, expression.IfNotExists(written, expression.Value(false))),
		expression.ConditionBuilder{}))
}

// Written implements secret.Meta.
func (s Secrets) Written(ctx context.Context, info secret.Info, receipt idempotency.Write) error {
	err := s.Table.Write(ctx, new(store.Tx).
		Update(SecretKey(info.Scope, info.Key),
			expression.Set(expression.Name("written"), expression.Value(true)).
				Set(expression.Name("updated_at"), expression.Value(Time(info.UpdatedAt))),
			expression.AttributeExists(expression.Name("pk"))).
		Receipt(receipt))
	if i, _ := cancelled(err); i == 0 {
		return fmt.Errorf("items: secret %s: %w", info.Key, secret.ErrNotFound)
	}
	return err
}

// Remove implements secret.Meta.
func (s Secrets) Remove(ctx context.Context, scope secret.Scope, key string, receipt idempotency.Write) error {
	err := s.Table.Write(ctx, new(store.Tx).
		Delete(SecretKey(scope, key), expression.AttributeExists(expression.Name("pk"))).
		Receipt(receipt))
	if i, _ := cancelled(err); i == 0 {
		return fmt.Errorf("items: secret %s: %w", key, secret.ErrNotFound)
	}
	return err
}

// Job implements secret.Jobs.
func (s Secrets) Job(ctx context.Context, id string) (secret.Job, error) {
	it, err := s.Table.Get(ctx, JobKey(id), true)
	if errors.Is(err, store.ErrNotFound) {
		return secret.Job{}, fmt.Errorf("items: job %s: %w", id, secret.ErrNotFound)
	}
	if err != nil {
		return secret.Job{}, err
	}
	j, err := Decode[Job](it)
	if err != nil {
		return secret.Job{}, err
	}
	out := secret.Job{ID: j.ID, PipelineID: j.PipelineID, ClusterID: j.ClusterID}
	if j.PipelineID == "" {
		return out, nil
	}
	pit, err := s.Table.Get(ctx, PipelineKey(j.PipelineID), true)
	if errors.Is(err, store.ErrNotFound) {
		// A deleted pipeline's job reads no repository.
		return out, nil
	}
	if err != nil {
		return secret.Job{}, err
	}
	p, err := Decode[Pipeline](pit)
	if err != nil {
		return secret.Job{}, err
	}
	out.Repository = p.Repository
	return out, nil
}
