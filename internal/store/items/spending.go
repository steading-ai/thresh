package items

import (
	"context"
	"errors"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"

	"github.com/steading-ai/thresh/internal/domain/spending"
	"github.com/steading-ai/thresh/internal/store"
)

// SpendingLedgerKey is the key of the month's spending ledger:
// `SPEND#<yyyy-mm>` / `LEDGER` (docs/data-model.md).
func SpendingLedgerKey(month string) store.Key {
	return store.Key{PK: "SPEND#" + month, SK: "LEDGER"}
}

// SpendingReservationKey is the key of an environment's spending
// reservation in its month: `SPEND#<yyyy-mm>` / `RESERVATION#<envID>`.
func SpendingReservationKey(month, envID string) store.Key {
	return store.Key{PK: "SPEND#" + month, SK: "RESERVATION#" + envID}
}

// SpendingLedger is the month's ledger: the estimate in micro-dollars and
// the limit it was created or last set with; no limit when absent.
type SpendingLedger struct {
	Estimate int64  `dynamodbav:"estimate"`
	Limit    *int64 `dynamodbav:"limit,omitempty"`
}

// SpendingReservation is one environment's reserved estimate, deleted
// when the environment ends.
type SpendingReservation struct {
	Month    string `dynamodbav:"-"`
	EnvID    string `dynamodbav:"env_id"`
	Estimate int64  `dynamodbav:"estimate"`
	Hourly   int64  `dynamodbav:"hourly_price_micros"`
	At       string `dynamodbav:"reserved_at"`
}

// Key implements Keyed.
func (r SpendingReservation) Key() store.Key { return SpendingReservationKey(r.Month, r.EnvID) }

// ledgerLimit is the update that keeps the month's ledger's limit at
// limit, creating the ledger at estimate 0 if there is none; a nil limit
// removes it.
func ledgerLimit(limit *int64) expression.UpdateBuilder {
	upd := expression.Set(expression.Name("estimate"), expression.IfNotExists(expression.Name("estimate"), expression.Value(0)))
	if limit != nil {
		return upd.Set(expression.Name("limit"), expression.Value(*limit))
	}
	return upd.Remove(expression.Name("limit"))
}

// createLedger creates the month's ledger at estimate 0 with limit, the
// organization's spending limit, unless it exists.
func createLedger(ctx context.Context, t *store.Table, month string, limit *int64) error {
	err := t.Write(ctx, new(store.Tx).Update(SpendingLedgerKey(month), ledgerLimit(limit), expression.AttributeNotExists(expression.Name("pk"))))
	var txErr *store.TxError
	if errors.As(err, &txErr) && txErr.Code == store.CodeConditionalCheckFailed {
		return nil
	}
	return err
}

// Spending reads the spending ledgers: spending.Store.
type Spending struct {
	Table *store.Table
}

var _ spending.Store = Spending{}

// Ledger implements spending.Store.
func (s Spending) Ledger(ctx context.Context, month string) (spending.Ledger, error) {
	its, err := s.Table.Range(ctx, "SPEND#"+month, "")
	if err != nil {
		return spending.Ledger{}, err
	}
	var out spending.Ledger
	for _, it := range its {
		k, err := store.KeyOf(it)
		if err != nil {
			return spending.Ledger{}, err
		}
		switch {
		case k == SpendingLedgerKey(month):
			l, err := Decode[SpendingLedger](it)
			if err != nil {
				return spending.Ledger{}, err
			}
			out.EstimateMicros, out.LimitMicros = l.Estimate, l.Limit
		default:
			r, err := Decode[SpendingReservation](it)
			if err != nil {
				return spending.Ledger{}, err
			}
			at, err := parseTime(r.At)
			if err != nil {
				return spending.Ledger{}, err
			}
			out.Reservations = append(out.Reservations, spending.Reservation{
				Month: month, EstimateMicros: r.Estimate, HourlyMicros: r.Hourly, At: at,
			})
		}
	}
	return out, nil
}
