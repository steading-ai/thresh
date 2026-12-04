// Package oidctest is a relying party for specs: it verifies a token
// against a key set as a relying party does, with the standard library
// only, sharing no code with the issuer.
package oidctest

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"strings"
)

// Verify checks token's ES256 signature against the key of jwks, a JSON
// Web Key Set (RFC 7517 section 5), that its header's kid names, and
// returns its header and claims. It checks no claim.
func Verify(token string, jwks []byte) (header, claims map[string]any, err error) {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return nil, nil, fmt.Errorf("oidctest: %d segments, want 3", len(parts))
	}
	if err := decode(parts[0], &header); err != nil {
		return nil, nil, err
	}
	if header["alg"] != "ES256" {
		return nil, nil, fmt.Errorf("oidctest: alg %v, want ES256", header["alg"])
	}
	var set struct {
		Keys []struct {
			Kty, Crv, X, Y, Kid, Alg string
		} `json:"keys"`
	}
	if err := json.Unmarshal(jwks, &set); err != nil {
		return nil, nil, fmt.Errorf("oidctest: key set: %w", err)
	}
	for _, k := range set.Keys {
		if k.Kid != header["kid"] {
			continue
		}
		if k.Kty != "EC" || k.Crv != "P-256" {
			return nil, nil, fmt.Errorf("oidctest: key %s is %s %s", k.Kid, k.Kty, k.Crv)
		}
		x, errX := base64.RawURLEncoding.DecodeString(k.X)
		y, errY := base64.RawURLEncoding.DecodeString(k.Y)
		sig, errS := base64.RawURLEncoding.DecodeString(parts[2])
		if err := errors.Join(errX, errY, errS); err != nil {
			return nil, nil, fmt.Errorf("oidctest: %w", err)
		}
		if len(sig) != 64 || len(x) != 32 || len(y) != 32 {
			return nil, nil, fmt.Errorf("oidctest: a signature of %d bytes and coordinates of %d and %d, want 64, 32 and 32", len(sig), len(x), len(y))
		}
		// The uncompressed point: 0x04, X, Y (SEC 1 section 2.3.3).
		pub, err := ecdsa.ParseUncompressedPublicKey(elliptic.P256(), append(append([]byte{4}, x...), y...))
		if err != nil {
			return nil, nil, fmt.Errorf("oidctest: key %s: %w", k.Kid, err)
		}
		sum := sha256.Sum256([]byte(parts[0] + "." + parts[1]))
		if !ecdsa.Verify(pub, sum[:], new(big.Int).SetBytes(sig[:32]), new(big.Int).SetBytes(sig[32:])) {
			return nil, nil, errors.New("oidctest: signature doesn't verify")
		}
		if err := decode(parts[1], &claims); err != nil {
			return nil, nil, err
		}
		return header, claims, nil
	}
	return nil, nil, fmt.Errorf("oidctest: no key %v in the key set", header["kid"])
}

func decode(segment string, v any) error {
	b, err := base64.RawURLEncoding.DecodeString(segment)
	if err != nil {
		return fmt.Errorf("oidctest: %w", err)
	}
	d := json.NewDecoder(strings.NewReader(string(b)))
	d.UseNumber()
	if err := d.Decode(v); err != nil {
		return fmt.Errorf("oidctest: %w", err)
	}
	return nil
}
