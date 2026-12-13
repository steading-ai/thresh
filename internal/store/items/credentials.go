package items

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"

	"github.com/steading-ai/thresh/internal/creds"
	"github.com/steading-ai/thresh/internal/store"
)

// Credentials keeps credential records as Credential items: creds.Records.
type Credentials struct {
	Table *store.Table
}

var _ creds.Records = Credentials{}

// Create implements creds.Records. A credential of an environment is
// created with its CredentialRef, in one transaction.
func (c Credentials) Create(ctx context.Context, r creds.Record) error {
	it, err := Encode(Credential{
		Hash: r.Hash, Kind: string(r.Kind), Subject: r.EnvID, EnvID: r.EnvID, JobID: r.JobID,
		Expiry: timeOrEmpty(r.Expiry),
	})
	if err != nil {
		return err
	}
	if r.EnvID == "" {
		return keyless("creating a credential", c.Table.Create(ctx, it))
	}
	ref, err := Encode(CredentialRef{EnvID: r.EnvID, Kind: string(r.Kind), Hash: r.Hash})
	if err != nil {
		return err
	}
	absent := expression.AttributeNotExists(expression.Name("pk"))
	return write(ctx, c.Table, new(store.Tx).Put(it, absent).Put(ref, absent))
}

// Get implements creds.Records.
func (c Credentials) Get(ctx context.Context, hash string) (creds.Record, error) {
	it, err := c.Table.Get(ctx, CredentialKey(hash), true)
	if errors.Is(err, store.ErrNotFound) {
		return creds.Record{}, creds.ErrTokenUnknown
	}
	if err != nil {
		return creds.Record{}, withoutKey(err)
	}
	return record(it)
}

// Revoke implements creds.Records with one conditional write, which
// replaces no revocation but creds.Outcome.
func (c Credentials) Revoke(ctx context.Context, hash string, why creds.Revocation, at time.Time) error {
	revocation := expression.Name("revocation")
	_, err := c.Table.Update(ctx, CredentialKey(hash),
		expression.Set(revocation, expression.Value(string(why))).
			Set(expression.Name("revoked_at"), expression.Value(Time(at))),
		expression.AttributeNotExists(revocation).Or(revocation.Equal(expression.Value(string(creds.Outcome)))))
	var cond *store.ConditionError
	switch {
	case errors.As(err, &cond):
		return fmt.Errorf("items: credential already revoked: %w", creds.ErrTokenRevoked)
	case errors.Is(err, store.ErrNotFound):
		return creds.ErrTokenUnknown
	}
	return keyless("revoking a credential", err)
}

// LiveAgent implements creds.Records.
func (c Credentials) LiveAgent(ctx context.Context, envID string) (string, error) {
	it, err := c.Table.Get(ctx, LiveAgentKey(envID), true)
	if errors.Is(err, store.ErrNotFound) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	live, err := Decode[LiveAgent](it)
	if err != nil {
		return "", err
	}
	return live.Hash, nil
}

// ReplaceAgent implements creds.Records in one transaction: the new
// credential and its reference, the LiveAgent item conditioned on
// previous, and previous's revocation.
func (c Credentials) ReplaceAgent(ctx context.Context, r creds.Record, previous string, at time.Time) error {
	cred, err := Encode(Credential{Hash: r.Hash, Kind: string(creds.KindAgent), Subject: r.EnvID, EnvID: r.EnvID, Expiry: timeOrEmpty(r.Expiry)})
	if err != nil {
		return err
	}
	ref, err := Encode(CredentialRef{EnvID: r.EnvID, Kind: string(creds.KindAgent), Hash: r.Hash})
	if err != nil {
		return err
	}
	live, err := Encode(LiveAgent{EnvID: r.EnvID, Hash: r.Hash})
	if err != nil {
		return err
	}
	absent := expression.AttributeNotExists(expression.Name("pk"))
	liveCond := absent
	if previous != "" {
		liveCond = expression.Name("hash").Equal(expression.Value(previous))
	}
	tx := new(store.Tx).Put(cred, absent).Put(ref, absent).Put(live, liveCond)
	if previous != "" {
		revocation := expression.Name("revocation")
		tx.Update(CredentialKey(previous),
			expression.Set(revocation, expression.Value(string(creds.Replaced))).
				Set(expression.Name("revoked_at"), expression.Value(Time(at))),
			expression.AttributeExists(expression.Name("pk")).And(expression.AttributeNotExists(revocation)))
	}
	err = c.Table.Write(ctx, tx)
	var txErr *store.TxError
	if !errors.As(err, &txErr) {
		return keyless("replacing an agent token", err)
	}
	if txErr.Retryable() {
		return fmt.Errorf("items: live agent token of %s: %w", r.EnvID, creds.ErrConflict)
	}
	if txErr.Code != store.CodeConditionalCheckFailed {
		return keyless("replacing an agent token", err)
	}
	switch txErr.Index {
	case 2:
		return fmt.Errorf("items: live agent token of %s moved: %w", r.EnvID, creds.ErrConflict)
	case 3:
		return fmt.Errorf("items: agent token being replaced: %w", creds.ErrTokenRevoked)
	}
	return keyless("replacing an agent token", err)
}

// ByEnvironment implements creds.Records: a consistent query of the
// environment's CredentialRefs, and a consistent read of each credential.
func (c Credentials) ByEnvironment(ctx context.Context, envID string, kind creds.Kind) ([]creds.Record, error) {
	refs, err := c.Table.Range(ctx, "ENV#"+envID, "CRED#"+string(kind)+"#")
	if err != nil {
		return nil, err
	}
	out := make([]creds.Record, 0, len(refs))
	for _, it := range refs {
		ref, err := Decode[CredentialRef](it)
		if err != nil {
			return nil, err
		}
		r, err := c.Get(ctx, ref.Hash)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, nil
}

func record(it store.Item) (creds.Record, error) {
	c, err := Decode[Credential](it)
	if err != nil {
		return creds.Record{}, err
	}
	expiry, err := parseTime(c.Expiry)
	if err != nil {
		return creds.Record{}, err
	}
	revoked, err := parseTime(c.RevokedAt)
	if err != nil {
		return creds.Record{}, err
	}
	return creds.Record{
		Hash: c.Hash, Kind: creds.Kind(c.Kind), EnvID: c.EnvID, JobID: c.JobID,
		Expiry: expiry, Revocation: creds.Revocation(c.Revocation), RevokedAt: revoked,
	}, nil
}

func timeOrEmpty(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return Time(t)
}

func parseTime(s string) (time.Time, error) {
	if s == "" {
		return time.Time{}, nil
	}
	t, err := time.Parse("2006-01-02T15:04:05.000Z", s)
	if err != nil {
		return time.Time{}, fmt.Errorf("items: time %q: %w", s, err)
	}
	return t, nil
}
