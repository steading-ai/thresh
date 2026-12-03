// Package keys is the key port that signs every token Thresh issues
// (docs/security.md "Keys", R26): ES256 over P-256, through KMS in AWS
// (internal/adapters/kms) or a file-backed key locally.
package keys

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"slices"
)

// Keys signs with the key keyID, and lists every key that may have signed
// a live token.
type Keys interface {
	// Sign returns an ES256 JWS signature over payload with the key keyID:
	// r and s, each 32 bytes big-endian (RFC 7518 section 3.4).
	Sign(ctx context.Context, keyID string, payload []byte) ([]byte, error)
	// PublicKeys lists every key that may have signed a live token.
	PublicKeys(ctx context.Context) ([]PublicKey, error)
}

// PublicKey is one verification key and its ID, the JWS `kid`.
type PublicKey struct {
	ID  string
	Key *ecdsa.PublicKey
}

// ErrUnknownKey reports a key ID the port doesn't hold.
var ErrUnknownKey = errors.New("keys: unknown key")

// Thumbprint returns the RFC 7638 JWK thumbprint of a P-256 key, in
// unpadded base64url, the ID a key gets when nothing else names it.
func Thumbprint(pub *ecdsa.PublicKey) (string, error) {
	x, y, err := coordinates(pub)
	if err != nil {
		return "", err
	}
	// RFC 7638 section 3.2: the required members, in lexicographic order,
	// with no whitespace.
	canonical := fmt.Sprintf(`{"crv":"P-256","kty":"EC","x":"%s","y":"%s"}`, x, y)
	sum := sha256.Sum256([]byte(canonical))
	return base64.RawURLEncoding.EncodeToString(sum[:]), nil
}

func coordinates(pub *ecdsa.PublicKey) (x, y string, err error) {
	if pub == nil || pub.Curve != elliptic.P256() {
		return "", "", errors.New("keys: not a P-256 public key")
	}
	raw, err := pub.Bytes()
	if err != nil {
		return "", "", fmt.Errorf("keys: %w", err)
	}
	// raw is the uncompressed point: 0x04, X, Y (SEC 1 section 2.3.3).
	return base64.RawURLEncoding.EncodeToString(raw[1:33]), base64.RawURLEncoding.EncodeToString(raw[33:65]), nil
}

type jwk struct {
	Kty string `json:"kty"`
	Crv string `json:"crv"`
	X   string `json:"x"`
	Y   string `json:"y"`
	Kid string `json:"kid"`
	Use string `json:"use"`
	Alg string `json:"alg"`
}

// JWKS returns the JSON Web Key Set (RFC 7517 section 5) that publishes
// keys, ordered by ID.
func JWKS(keys []PublicKey) ([]byte, error) {
	set := struct {
		Keys []jwk `json:"keys"`
	}{Keys: []jwk{}}
	for _, k := range keys {
		x, y, err := coordinates(k.Key)
		if err != nil {
			return nil, fmt.Errorf("keys: key %s: %w", k.ID, err)
		}
		set.Keys = append(set.Keys, jwk{Kty: "EC", Crv: "P-256", X: x, Y: y, Kid: k.ID, Use: "sig", Alg: "ES256"})
	}
	slices.SortFunc(set.Keys, func(a, b jwk) int {
		switch {
		case a.Kid < b.Kid:
			return -1
		case a.Kid > b.Kid:
			return 1
		}
		return 0
	})
	return json.Marshal(set)
}

// Raw writes an ECDSA signature as JWS wants it: r and s, each left-padded
// to 32 bytes.
func Raw(r, s *big.Int) []byte {
	out := make([]byte, 64)
	r.FillBytes(out[:32])
	s.FillBytes(out[32:])
	return out
}
