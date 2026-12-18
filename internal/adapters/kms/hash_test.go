package kms_test

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"errors"

	awskms "github.com/aws/aws-sdk-go-v2/service/kms"
	"github.com/aws/aws-sdk-go-v2/service/kms/types"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/adapters/kms"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// fakeMACs answers GenerateMac as KMS's HMAC_SHA_256 does, with a key of
// its own per key ID, and records each request.
type fakeMACs struct {
	keys     map[string][]byte
	requests []*awskms.GenerateMacInput
	// empty, when set, answers with no MAC.
	empty bool
}

func (f *fakeMACs) GenerateMac(_ context.Context, in *awskms.GenerateMacInput, _ ...func(*awskms.Options)) (*awskms.GenerateMacOutput, error) {
	f.requests = append(f.requests, in)
	k, ok := f.keys[*in.KeyId]
	if !ok {
		return nil, errors.New("NotFoundException: no such key")
	}
	if f.empty {
		return &awskms.GenerateMacOutput{}, nil
	}
	m := hmac.New(sha256.New, k)
	m.Write(in.Message)
	return &awskms.GenerateMacOutput{Mac: m.Sum(nil), KeyId: in.KeyId, MacAlgorithm: in.MacAlgorithm}, nil
}

var _ = Describe("deriving the request-hash keys", Label(testsupport.Unit, testsupport.Req(27)), func() {
	var f *fakeMACs
	BeforeEach(func() {
		testsupport.ForbidNetwork()
		f = &fakeMACs{keys: map[string][]byte{"alias/current": []byte("current material"), "alias/old": []byte("old material")}}
	})

	It("derives each key, in order, as its HMAC-SHA-256 of the label", func(ctx SpecContext) {
		got, err := kms.HashKeys(ctx, f, "alias/current", "alias/old")
		Expect(err).NotTo(HaveOccurred())
		Expect(got).To(HaveLen(2))
		for i, id := range []string{"alias/current", "alias/old"} {
			m := hmac.New(sha256.New, f.keys[id])
			m.Write([]byte(kms.HashLabel))
			Expect(got[i]).To(Equal(m.Sum(nil)), id)
			Expect(f.requests[i].MacAlgorithm).To(Equal(types.MacAlgorithmSpecHmacSha256))
		}
		Expect(got[0]).NotTo(Equal(got[1]))
	})

	It("derives the same key from the same KMS key every time, so every cold start agrees", func(ctx SpecContext) {
		first, err := kms.HashKeys(ctx, f, "alias/current")
		Expect(err).NotTo(HaveOccurred())
		again, err := kms.HashKeys(ctx, f, "alias/current")
		Expect(err).NotTo(HaveOccurred())
		Expect(again).To(Equal(first))
	})

	It("fails naming the key KMS refused", func(ctx SpecContext) {
		_, err := kms.HashKeys(ctx, f, "alias/current", "alias/missing")
		Expect(err).To(MatchError(ContainSubstring("hash key from alias/missing")))
	})

	It("fails when KMS returns no MAC, rather than hash under an empty key", func(ctx SpecContext) {
		f.empty = true
		_, err := kms.HashKeys(ctx, f, "alias/current")
		Expect(err).To(MatchError(ContainSubstring("returned no MAC")))
	})
})
