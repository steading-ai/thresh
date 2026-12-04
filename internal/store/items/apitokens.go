package items

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/steading-ai/workshop/idempotency"

	"github.com/steading-ai/thresh/internal/creds/apitoken"
	"github.com/steading-ai/thresh/internal/store"
)

// APIToken describes a native API token, `TOKEN#<tokenID>` / `TOKEN`,
// listed under `ORG#TOKENS` by ID, so newest last. Its credential item,
// `CRED#<hash>`, is what a request's token is verified against; both are
// written together.
type APIToken struct {
	ID          string   `dynamodbav:"token_id"`
	Hash        string   `dynamodbav:"hash"`
	Description string   `dynamodbav:"description"`
	Scope       string   `dynamodbav:"scope"`
	Pipelines   []string `dynamodbav:"pipelines,omitempty"`
	ExpiresAt   string   `dynamodbav:"expiry,omitempty"`
	CreatedAt   string   `dynamodbav:"created_at"`
	RevokedAt   string   `dynamodbav:"revoked_at,omitempty"`
}

// APITokenKey is the key of token id's description.
func APITokenKey(id string) store.Key { return store.Key{PK: "TOKEN#" + id, SK: "TOKEN"} }

// Key implements Keyed.
func (t APIToken) Key() store.Key { return APITokenKey(t.ID) }

// Parent implements Parented.
func (t APIToken) Parent() store.Key { return store.Key{PK: orgTokens, SK: t.ID} }

const orgTokens = "ORG#TOKENS"

// revokedAPIToken is the revocation of a native API token's credential.
const revokedAPIToken = "revoked"

// APITokens keeps native API tokens: apitoken.Store.
type APITokens struct {
	Table *store.Table
}

var _ apitoken.Store = APITokens{}

// Create implements apitoken.Store.
func (a APITokens) Create(ctx context.Context, t apitoken.Token, hash string, receipt idempotency.Write) error {
	desc, err := Encode(APIToken{
		ID: t.ID, Hash: hash, Description: t.Description, Scope: t.Scope.String(), Pipelines: t.Pipelines,
		ExpiresAt: timeOrEmpty(t.ExpiresAt), CreatedAt: Time(t.CreatedAt),
	})
	if err != nil {
		return err
	}
	cred, err := Encode(Credential{
		Hash: hash, Kind: apitoken.Kind, Subject: t.ID, Scope: t.Scope.String(), Pipelines: t.Pipelines,
		Expiry: timeOrEmpty(t.ExpiresAt),
	})
	if err != nil {
		return err
	}
	absent := expression.AttributeNotExists(expression.Name("pk"))
	tx := new(store.Tx).Put(desc, absent).Put(cred, absent)
	if err := withReceipt(tx, receipt); err != nil {
		return err
	}
	return write(ctx, a.Table, tx)
}

// writeAttempts bounds the sends of a token's transaction that DynamoDB
// cancels for a conflict with another write or for throttling.
const writeAttempts = 3

// write sends tx, again when DynamoDB cancels it for a reason a retry may
// get past, and reports a cancellation without the key of the action
// that caused it, which may be a credential's, holding its token's hash.
func write(ctx context.Context, t *store.Table, tx *store.Tx) error {
	var txErr *store.TxError
	for attempt := range writeAttempts {
		if attempt > 0 {
			// Outlast the conflicting transaction, which usually clears
			// within milliseconds.
			select {
			case <-ctx.Done():
				return &keylessTxError{txErr}
			case <-time.After(time.Duration(10+rand.IntN(40)) * time.Millisecond):
			}
		}
		err := t.Write(ctx, tx)
		if !errors.As(err, &txErr) {
			return err
		}
		if !txErr.Retryable() {
			break
		}
	}
	return &keylessTxError{txErr}
}

// keylessTxError is a cancelled transaction reported without its key.
type keylessTxError struct{ *store.TxError }

func (e *keylessTxError) Error() string {
	return fmt.Sprintf("items: token transaction cancelled by action %d (%s): %s", e.Index, e.Action, e.Code)
}

// Unwrap returns the store's TxError, for errors.As.
func (e *keylessTxError) Unwrap() error { return e.TxError }

// ByHash implements apitoken.Store from the credential alone, so a
// request's verification is one read.
func (a APITokens) ByHash(ctx context.Context, hash string) (apitoken.Token, error) {
	it, err := a.Table.Get(ctx, CredentialKey(hash), true)
	if errors.Is(err, store.ErrNotFound) {
		return apitoken.Token{}, apitoken.ErrUnknown
	}
	if err != nil {
		return apitoken.Token{}, withoutKey(err)
	}
	c, err := Decode[Credential](it)
	if err != nil {
		return apitoken.Token{}, err
	}
	if c.Kind != apitoken.Kind {
		return apitoken.Token{}, apitoken.ErrUnknown
	}
	scope, err := apitoken.ParseScope(c.Scope)
	if err != nil {
		return apitoken.Token{}, err
	}
	expiry, err := parseTime(c.Expiry)
	if err != nil {
		return apitoken.Token{}, err
	}
	revoked, err := parseTime(c.RevokedAt)
	if err != nil {
		return apitoken.Token{}, err
	}
	return apitoken.Token{ID: c.Subject, Scope: scope, Pipelines: c.Pipelines, ExpiresAt: expiry, RevokedAt: revoked}, nil
}

// Get implements apitoken.Store.
func (a APITokens) Get(ctx context.Context, id string) (apitoken.Token, error) {
	t, err := a.get(ctx, id)
	if err != nil {
		return apitoken.Token{}, err
	}
	return t.token()
}

func (a APITokens) get(ctx context.Context, id string) (APIToken, error) {
	it, err := a.Table.Get(ctx, APITokenKey(id), true)
	if errors.Is(err, store.ErrNotFound) {
		return APIToken{}, apitoken.ErrNotFound
	}
	if err != nil {
		return APIToken{}, err
	}
	return Decode[APIToken](it)
}

// Revoke implements apitoken.Store: it sets the description's
// `revoked_at` and the credential's revocation in one transaction, each
// conditioned on its not being revoked.
func (a APITokens) Revoke(ctx context.Context, id string, at time.Time, receipt idempotency.Write) error {
	t, err := a.get(ctx, id)
	if err != nil {
		return err
	}
	revokedAt := expression.Name("revoked_at")
	tx := new(store.Tx).
		Update(APITokenKey(id), expression.Set(revokedAt, expression.Value(Time(at))), expression.AttributeNotExists(revokedAt)).
		Update(CredentialKey(t.Hash),
			expression.Set(expression.Name("revocation"), expression.Value(revokedAPIToken)).Set(revokedAt, expression.Value(Time(at))),
			expression.AttributeNotExists(expression.Name("revocation")))
	if err := withReceipt(tx, receipt); err != nil {
		return err
	}
	err = write(ctx, a.Table, tx)
	var txErr *store.TxError
	if errors.As(err, &txErr) && txErr.Index < 2 && txErr.Code == store.CodeConditionalCheckFailed {
		return fmt.Errorf("items: token %s: %w", id, apitoken.ErrRevoked)
	}
	return err
}

// Commit implements apitoken.Store.
func (a APITokens) Commit(ctx context.Context, receipt idempotency.Write) error {
	tx := new(store.Tx)
	if err := withReceipt(tx, receipt); err != nil {
		return err
	}
	if tx.Len() == 0 {
		return nil
	}
	return write(ctx, a.Table, tx)
}

// listPages bounds the index pages one List reads to fill a page of
// unrevoked tokens; past it, List returns the tokens it has and a cursor
// after the last token it read.
const listPages = 8

// List implements apitoken.Store from the by_parent index, which is
// eventually consistent: a token issued or revoked just now may be
// missing from it, or listed as it was.
func (a APITokens) List(ctx context.Context, includeRevoked bool, after string, limit int) ([]apitoken.Token, string, error) {
	var start store.Item
	if after != "" {
		start = store.Item{
			"pk": &types.AttributeValueMemberS{Value: APITokenKey(after).PK}, "sk": &types.AttributeValueMemberS{Value: "TOKEN"},
			parentPK: &types.AttributeValueMemberS{Value: orgTokens}, parentSK: &types.AttributeValueMemberS{Value: after},
		}
	}
	var (
		out  []apitoken.Token
		last string
	)
	for pages := 0; ; pages++ {
		if pages == listPages {
			return out, last, nil
		}
		page, next, err := a.Table.IndexPage(ctx, byParent, parentPK, orgTokens, int32(limit)+1, true, start)
		if err != nil {
			return nil, "", err
		}
		for _, it := range page {
			d, err := Decode[APIToken](it)
			if err != nil {
				return nil, "", err
			}
			last = d.ID
			if d.RevokedAt != "" && !includeRevoked {
				continue
			}
			t, err := d.token()
			if err != nil {
				return nil, "", err
			}
			if out = append(out, t); len(out) > limit {
				return out[:limit], out[limit-1].ID, nil
			}
		}
		if next == nil {
			return out, "", nil
		}
		start = next
	}
}

func (d APIToken) token() (apitoken.Token, error) {
	scope, err := apitoken.ParseScope(d.Scope)
	if err != nil {
		return apitoken.Token{}, err
	}
	t := apitoken.Token{ID: d.ID, Description: d.Description, Scope: scope, Pipelines: d.Pipelines}
	for _, f := range []struct {
		dst *time.Time
		src string
	}{{&t.ExpiresAt, d.ExpiresAt}, {&t.CreatedAt, d.CreatedAt}, {&t.RevokedAt, d.RevokedAt}} {
		if *f.dst, err = parseTime(f.src); err != nil {
			return apitoken.Token{}, err
		}
	}
	return t, nil
}

// withoutKey returns err without the store's wrapping, which names the
// item's key: a credential's key holds its token's hash, which no log
// may hold.
func withoutKey(err error) error {
	if inner := errors.Unwrap(err); inner != nil {
		err = inner
	}
	return fmt.Errorf("items: reading a credential: %w", err)
}

// withReceipt adds receipt, a write Receipts made, to tx, when it isn't
// nil.
func withReceipt(tx *store.Tx, receipt idempotency.Write) error {
	if receipt == nil {
		return nil
	}
	it, ok := receipt.(store.Item)
	if !ok {
		return fmt.Errorf("items: %T is not a receipt Receipts made", receipt)
	}
	tx.Put(it, expression.AttributeNotExists(expression.Name("pk")))
	return nil
}
