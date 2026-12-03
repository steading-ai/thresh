// Package kms implements the key port (internal/creds/keys) with AWS KMS
// asymmetric keys of key spec ECC_NIST_P256, signing with ECDSA_SHA_256,
// which is JWS ES256 (docs/security.md "Keys").
package kms

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/sha256"
	"crypto/x509"
	"encoding/asn1"
	"errors"
	"fmt"
	"math/big"
	"slices"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	awskms "github.com/aws/aws-sdk-go-v2/service/kms"
	"github.com/aws/aws-sdk-go-v2/service/kms/types"

	"github.com/steading-ai/thresh/internal/creds/keys"
)

// API is the part of the KMS client the adapter calls.
type API interface {
	Sign(ctx context.Context, in *awskms.SignInput, opts ...func(*awskms.Options)) (*awskms.SignOutput, error)
	GetPublicKey(ctx context.Context, in *awskms.GetPublicKeyInput, opts ...func(*awskms.Options)) (*awskms.GetPublicKeyOutput, error)
}

// Keys signs with KMS keys, named by the key IDs or ARNs it is given,
// which are also their JWS key IDs. It reads each public key from KMS
// once and keeps it, so verification never calls KMS.
type Keys struct {
	api API
	ids []string

	mu     sync.Mutex
	public []keys.PublicKey
}

// New returns the port over the KMS keys ids: the one that signs and the
// ones whose tokens may still be live, during a rotation.
func New(api API, ids ...string) *Keys {
	return &Keys{api: api, ids: ids}
}

// Open returns the port over the KMS keys ids, with a client from the
// default AWS configuration.
func Open(ctx context.Context, ids ...string) (*Keys, error) {
	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		return nil, fmt.Errorf("kms: AWS configuration: %w", err)
	}
	return New(awskms.NewFromConfig(cfg), ids...), nil
}

// Sign implements keys.Keys. It sends KMS the SHA-256 digest of payload,
// so payload's size is unbounded, and converts KMS's DER signature to the
// JWS form.
func (k *Keys) Sign(ctx context.Context, keyID string, payload []byte) ([]byte, error) {
	if !slices.Contains(k.ids, keyID) {
		return nil, fmt.Errorf("%w: %s", keys.ErrUnknownKey, keyID)
	}
	sum := sha256.Sum256(payload)
	out, err := k.api.Sign(ctx, &awskms.SignInput{
		KeyId:            aws.String(keyID),
		Message:          sum[:],
		MessageType:      types.MessageTypeDigest,
		SigningAlgorithm: types.SigningAlgorithmSpecEcdsaSha256,
	})
	if err != nil {
		return nil, fmt.Errorf("kms: sign with %s: %w", keyID, err)
	}
	var sig struct{ R, S *big.Int }
	rest, err := asn1.Unmarshal(out.Signature, &sig)
	if err != nil || len(rest) != 0 || !scalar(sig.R) || !scalar(sig.S) {
		return nil, errors.New("kms: the signature isn't a DER P-256 ECDSA signature")
	}
	return keys.Raw(sig.R, sig.S), nil
}

// PublicKeys implements keys.Keys.
func (k *Keys) PublicKeys(ctx context.Context) ([]keys.PublicKey, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.public != nil {
		return slices.Clone(k.public), nil
	}
	var public []keys.PublicKey
	for _, id := range k.ids {
		out, err := k.api.GetPublicKey(ctx, &awskms.GetPublicKeyInput{KeyId: aws.String(id)})
		if err != nil {
			return nil, fmt.Errorf("kms: public key of %s: %w", id, err)
		}
		if out.KeySpec != types.KeySpecEccNistP256 {
			return nil, fmt.Errorf("kms: %s is %s, not ECC_NIST_P256", id, out.KeySpec)
		}
		parsed, err := x509.ParsePKIXPublicKey(out.PublicKey)
		if err != nil {
			return nil, fmt.Errorf("kms: public key of %s: %w", id, err)
		}
		pub, ok := parsed.(*ecdsa.PublicKey)
		if !ok || pub.Curve != elliptic.P256() {
			return nil, fmt.Errorf("kms: %s isn't a P-256 key", id)
		}
		public = append(public, keys.PublicKey{ID: id, Key: pub})
	}
	k.public = public
	return slices.Clone(public), nil
}

// scalar reports whether n is a positive integer of at most 256 bits, as
// each half of a P-256 signature is.
func scalar(n *big.Int) bool { return n != nil && n.Sign() > 0 && n.BitLen() <= 256 }
