package creds

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"strings"
	"time"
)

// AcquisitionClaims are an acquisition token's claims (docs/security.md
// "Credentials"): the environment, its job, the token's ID and expiry.
type AcquisitionClaims struct {
	Env    string `json:"sub"`
	Job    string `json:"job"`
	ID     string `json:"jti"`
	Expiry int64  `json:"exp"`
}

type header struct {
	Alg string `json:"alg"`
	Typ string `json:"typ"`
	Kid string `json:"kid"`
}

// IssueAcquisition issues the acquisition token of envID for jobID,
// accepted until expiry: `bkjat_` and a compact JWS, ES256, signed by
// SigningKey.
func (s *Service) IssueAcquisition(ctx context.Context, envID, jobID string, expiry time.Time) (string, error) {
	jti := make([]byte, 16)
	if _, err := rand.Read(jti); err != nil {
		return "", fmt.Errorf("creds: %w", err)
	}
	claims := AcquisitionClaims{Env: envID, Job: jobID, ID: hex.EncodeToString(jti), Expiry: expiry.Unix()}
	h, err := json.Marshal(header{Alg: "ES256", Typ: "JWT", Kid: s.SigningKey})
	if err != nil {
		return "", fmt.Errorf("creds: %w", err)
	}
	c, err := json.Marshal(claims)
	if err != nil {
		return "", fmt.Errorf("creds: %w", err)
	}
	input := segment(h) + "." + segment(c)
	sig, err := s.Keys.Sign(ctx, s.SigningKey, []byte(input))
	if err != nil {
		return "", fmt.Errorf("creds: sign acquisition token: %w", err)
	}
	token := PrefixAcquisition + input + "." + segment(sig)
	err = s.Records.Create(ctx, Record{Hash: Hash(token), Kind: KindAcquisition, EnvID: envID, JobID: jobID, Expiry: time.Unix(claims.Expiry, 0)})
	if err != nil {
		return "", err
	}
	return token, nil
}

func segment(b []byte) string { return base64.RawURLEncoding.EncodeToString(b) }

// VerifyAcquisition returns the claims of an acquisition token whose
// signature verifies against a published key, that hasn't expired, and
// that is recorded and live. It may be presented again until SpendAcquisition
// spends it, because the agent repeats a registration whose response was
// lost (docs/security.md "Acquisition token"); after that it fails with
// ErrTokenUsed.
func (s *Service) VerifyAcquisition(ctx context.Context, token string) (AcquisitionClaims, error) {
	claims, err := s.verifySignature(ctx, token)
	if err != nil {
		return AcquisitionClaims{}, err
	}
	if !s.now().Before(time.Unix(claims.Expiry, 0)) {
		return AcquisitionClaims{}, ErrTokenExpired
	}
	r, err := s.Records.Get(ctx, Hash(token))
	if err != nil {
		return AcquisitionClaims{}, err
	}
	switch {
	case r.Kind != KindAcquisition || r.EnvID != claims.Env || r.JobID != claims.Job:
		return AcquisitionClaims{}, ErrTokenUnknown
	case r.Revocation == Spent:
		return AcquisitionClaims{}, ErrTokenUsed
	case r.Revocation != "":
		return AcquisitionClaims{}, ErrTokenRevoked
	}
	return claims, nil
}

// SpendAcquisition spends an acquisition token when its environment's
// agent acquires the job; a later verification fails with ErrTokenUsed.
// The spend is one conditional write, so of concurrent spends exactly one
// succeeds, and the others fail as the token's revocation says.
func (s *Service) SpendAcquisition(ctx context.Context, token string) error {
	if _, err := s.VerifyAcquisition(ctx, token); err != nil {
		return err
	}
	err := s.Records.Revoke(ctx, Hash(token), Spent, s.now())
	if !errors.Is(err, ErrTokenRevoked) {
		return err
	}
	r, err := s.Records.Get(ctx, Hash(token))
	if err != nil {
		return err
	}
	if r.Revocation == Spent {
		return ErrTokenUsed
	}
	return ErrTokenRevoked
}

// verifySignature checks the token's form and its ES256 signature against
// the published key its header names, before anything reads the store.
func (s *Service) verifySignature(ctx context.Context, token string) (AcquisitionClaims, error) {
	body, ok := strings.CutPrefix(token, PrefixAcquisition)
	parts := strings.Split(body, ".")
	if !ok || len(parts) != 3 {
		return AcquisitionClaims{}, ErrTokenMalformed
	}
	var h header
	var claims AcquisitionClaims
	if decodeJSON(parts[0], &h) != nil || decodeJSON(parts[1], &claims) != nil || h.Alg != "ES256" {
		return AcquisitionClaims{}, ErrTokenMalformed
	}
	sig, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil || len(sig) != 64 {
		return AcquisitionClaims{}, ErrTokenMalformed
	}
	published, err := s.Keys.PublicKeys(ctx)
	if err != nil {
		return AcquisitionClaims{}, fmt.Errorf("creds: %w", err)
	}
	sum := sha256.Sum256([]byte(parts[0] + "." + parts[1]))
	r, ss := new(big.Int).SetBytes(sig[:32]), new(big.Int).SetBytes(sig[32:])
	for _, k := range published {
		if k.ID == h.Kid && ecdsa.Verify(k.Key, sum[:], r, ss) {
			return claims, nil
		}
	}
	return AcquisitionClaims{}, ErrTokenSignature
}

func decodeJSON(seg string, v any) error {
	b, err := base64.RawURLEncoding.DecodeString(seg)
	if err != nil {
		return err
	}
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	return d.Decode(v)
}
