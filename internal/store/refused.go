package store

import "errors"

// Refused reports whether err is a write refused by its condition: a stale
// version, a failed condition, a create of an item that exists, or a
// transaction cancelled by a failed condition. A redelivered stream
// record's effect is refused this way (internal/reactor.Conditional).
func Refused(err error) bool {
	var stale ErrStale
	var cond *ConditionError
	var tx *TxError
	switch {
	case errors.As(err, &stale), errors.As(err, &cond), errors.Is(err, ErrExists):
		return true
	case errors.As(err, &tx):
		return tx.Code == CodeConditionalCheckFailed
	}
	return false
}
