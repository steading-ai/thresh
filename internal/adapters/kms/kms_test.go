package kms_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/asn1"
	"errors"
	"math/big"
	"sync"
	"time"

	awskms "github.com/aws/aws-sdk-go-v2/service/kms"
	"github.com/aws/aws-sdk-go-v2/service/kms/types"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/adapters/kms"
	"github.com/steading-ai/thresh/internal/creds"
	"github.com/steading-ai/thresh/internal/testsupport"
)

const keyARN = "arn:aws:kms:us-east-1:111122223333:key/1234abcd-12ab-34cd-56ef-1234567890ab"

// fakeKMS signs digests with a P-256 key, as KMS's ECDSA_SHA_256 does,
// returning DER signatures and a DER SubjectPublicKeyInfo.
type fakeKMS struct {
	key         *ecdsa.PrivateKey
	publicCalls int
	// signature, when set, is returned in place of a real one.
	signature []byte
}

func (f *fakeKMS) Sign(_ context.Context, in *awskms.SignInput, _ ...func(*awskms.Options)) (*awskms.SignOutput, error) {
	if *in.KeyId != keyARN || in.MessageType != types.MessageTypeDigest || in.SigningAlgorithm != types.SigningAlgorithmSpecEcdsaSha256 {
		return nil, errors.New("fakeKMS: unexpected sign request")
	}
	if f.signature != nil {
		return &awskms.SignOutput{Signature: f.signature, KeyId: in.KeyId}, nil
	}
	sig, err := ecdsa.SignASN1(rand.Reader, f.key, in.Message)
	return &awskms.SignOutput{Signature: sig, KeyId: in.KeyId}, err
}

func (f *fakeKMS) GetPublicKey(_ context.Context, in *awskms.GetPublicKeyInput, _ ...func(*awskms.Options)) (*awskms.GetPublicKeyOutput, error) {
	f.publicCalls++
	der, err := x509.MarshalPKIXPublicKey(&f.key.PublicKey)
	return &awskms.GetPublicKeyOutput{PublicKey: der, KeyId: in.KeyId, KeySpec: types.KeySpecEccNistP256}, err
}

// records keeps credential records in memory.
type records struct {
	mu sync.Mutex
	m  map[string]creds.Record
}

func (r *records) Create(_ context.Context, rec creds.Record) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.m[rec.Hash] = rec
	return nil
}

func (r *records) Get(_ context.Context, hash string) (creds.Record, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	rec, ok := r.m[hash]
	if !ok {
		return creds.Record{}, creds.ErrTokenUnknown
	}
	return rec, nil
}

func (r *records) Revoke(context.Context, string, creds.Revocation, time.Time) error { return nil }

func (r *records) ByEnvironment(context.Context, string, creds.Kind) ([]creds.Record, error) {
	return nil, nil
}

func (r *records) LiveAgent(context.Context, string) (string, error) { return "", nil }

func (r *records) ReplaceAgent(context.Context, creds.Record, string, time.Time) error { return nil }

var _ = Describe("The KMS key port", Label(testsupport.Unit, testsupport.Req(26)), func() {
	BeforeEach(testsupport.ForbidNetwork)

	It("signs acquisition tokens the verifier accepts, reading the public key from KMS once", func(ctx SpecContext) {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		Expect(err).NotTo(HaveOccurred())
		fake := &fakeKMS{key: key}
		port := kms.New(fake, keyARN)
		svc := &creds.Service{Records: &records{m: map[string]creds.Record{}}, Keys: port, SigningKey: keyARN}

		for range 3 {
			token, err := svc.IssueAcquisition(ctx, "env-1", "job-1", time.Now().Add(time.Minute))
			Expect(err).NotTo(HaveOccurred())
			claims, err := svc.VerifyAcquisition(ctx, token)
			Expect(err).NotTo(HaveOccurred())
			Expect(claims.Env).To(Equal("env-1"))
		}
		Expect(fake.publicCalls).To(Equal(1))
	})

	It("refuses a signature whose halves don't fit P-256", func(ctx SpecContext) {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		Expect(err).NotTo(HaveOccurred())
		huge := new(big.Int).Lsh(big.NewInt(1), 300)
		bad, err := asn1.Marshal(struct{ R, S *big.Int }{huge, big.NewInt(1)})
		Expect(err).NotTo(HaveOccurred())
		_, err = kms.New(&fakeKMS{key: key, signature: bad}, keyARN).Sign(ctx, keyARN, []byte("x"))
		Expect(err).To(MatchError(ContainSubstring("isn't a DER P-256 ECDSA signature")))
	})

	It("refuses a key it wasn't given, and a key that isn't P-256", func(ctx SpecContext) {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		Expect(err).NotTo(HaveOccurred())
		_, err = kms.New(&fakeKMS{key: key}, keyARN).Sign(ctx, "alias/other", []byte("x"))
		Expect(err).To(MatchError(ContainSubstring("unknown key")))

		p384, err := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
		Expect(err).NotTo(HaveOccurred())
		_, err = kms.New(&fakeKMS{key: p384}, keyARN).PublicKeys(ctx)
		Expect(err).To(MatchError(ContainSubstring("isn't a P-256 key")))
	})
})
