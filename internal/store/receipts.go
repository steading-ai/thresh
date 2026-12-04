package store

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/steading-ai/workshop/idempotency"
	"github.com/steading-ai/workshop/idempotency/dynamostore"

	"github.com/steading-ai/thresh/internal/infra/defs"
)

// Receipts keeps idempotency receipts in the table, each at
// `RECEIPT#<principal>#<key>` / `RECEIPT`, where the key hashes the
// procedure and the request ID: idempotency.Store (R8). A receipt is
// written only by the transaction of the work it records (Tx.Receipt), so
// a transaction that fails leaves none. It expires through the table's
// time to live.
type Receipts struct {
	Table *Table
}

var _ idempotency.Store = Receipts{}

// ReceiptKey is the key of k's receipt.
func ReceiptKey(k idempotency.Key) Key {
	h := sha256.New()
	for _, part := range []string{k.Procedure, k.RequestID} {
		h.Write([]byte(strconv.Itoa(len(part)) + ":" + part))
	}
	return Key{PK: "RECEIPT#" + k.Principal + "#" + base64.RawURLEncoding.EncodeToString(h.Sum(nil)), SK: "RECEIPT"}
}

// Lookup implements idempotency.Store.
func (r Receipts) Lookup(ctx context.Context, k idempotency.Key) (idempotency.Receipt, bool, error) {
	it, err := r.Table.Get(ctx, ReceiptKey(k), true)
	if errors.Is(err, ErrNotFound) {
		return idempotency.Receipt{}, false, nil
	}
	if err != nil {
		return idempotency.Receipt{}, false, err
	}
	hash, okH := it["hash"].(*types.AttributeValueMemberB)
	response, okR := it["response"].(*types.AttributeValueMemberB)
	expiry, okE := it[defs.Thresh.TTLAttribute].(*types.AttributeValueMemberN)
	if !okH || !okR || !okE || len(hash.Value) != sha256.Size {
		return idempotency.Receipt{}, false, fmt.Errorf("store: receipt %s is missing an attribute", ReceiptKey(k))
	}
	secs, err := strconv.ParseInt(expiry.Value, 10, 64)
	if err != nil {
		return idempotency.Receipt{}, false, fmt.Errorf("store: receipt %s: %w", ReceiptKey(k), err)
	}
	out := idempotency.Receipt{Response: response.Value, ExpiresAt: time.Unix(secs, 0)}
	copy(out.Hash[:], hash.Value)
	return out, true, nil
}

// ReceiptWrite implements idempotency.Store: the write is the receipt's
// item, which Tx.Receipt adds to a transaction.
func (r Receipts) ReceiptWrite(k idempotency.Key, hash [32]byte, response []byte, expiresAt time.Time) (idempotency.Write, error) {
	if len(response) > dynamostore.MaxResponse {
		return nil, fmt.Errorf("%w: %d bytes", dynamostore.ErrTooLarge, len(response))
	}
	key := ReceiptKey(k)
	return Item{
		"pk":                     &types.AttributeValueMemberS{Value: key.PK},
		"sk":                     &types.AttributeValueMemberS{Value: key.SK},
		"hash":                   &types.AttributeValueMemberB{Value: hash[:]},
		"response":               &types.AttributeValueMemberB{Value: response},
		defs.Thresh.TTLAttribute: &types.AttributeValueMemberN{Value: strconv.FormatInt(expiresAt.Unix(), 10)},
	}, nil
}

// Receipt adds receipt, a write Receipts.ReceiptWrite made, to tx when it
// isn't nil, as a put conditioned on no receipt existing for its key: a
// second receipt for the key fails the transaction, and the work with it.
// It counts toward MaxTxActions like any action.
func (tx *Tx) Receipt(receipt idempotency.Write) *Tx {
	if receipt == nil {
		return tx
	}
	it, ok := receipt.(Item)
	if !ok {
		tx.actions = append(tx.actions, action{kind: ActionPut, err: fmt.Errorf("%T is not a receipt Receipts made", receipt)})
		return tx
	}
	return tx.Put(it, expression.AttributeNotExists(expression.Name("pk")))
}
