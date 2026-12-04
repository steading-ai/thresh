package kms

import (
	"context"
	"errors"

	"github.com/steading-ai/thresh/internal/creds/keys"
)

// ErrNoSigningKey reports a configuration naming neither KMS keys nor a
// key file.
var ErrNoSigningKey = errors.New("kms: set KMS keys or a key file")

// Signing opens the keys tokens are signed and verified with: the KMS keys
// ids, the first signing, when there are any, and otherwise the
// file-backed P-256 key at keyFile, generated when missing. It returns the
// keys and the ID of the signing key.
func Signing(ctx context.Context, ids []string, keyFile string) (keys.Keys, string, error) {
	switch {
	case len(ids) > 0:
		k, err := Open(ctx, ids...)
		if err != nil {
			return nil, "", err
		}
		return k, ids[0], nil
	case keyFile != "":
		local, err := keys.OpenLocal(keyFile)
		if err != nil {
			return nil, "", err
		}
		return local, local.ID(), nil
	}
	return nil, "", ErrNoSigningKey
}
