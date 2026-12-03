package creds_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/creds/keys"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// renamed signs with its own key whatever key ID it is asked for, so a
// forger can name a key it doesn't hold.
type renamed struct {
	*keys.Local
}

func (r renamed) Sign(ctx context.Context, _ string, payload []byte) ([]byte, error) {
	return r.Local.Sign(ctx, r.ID(), payload)
}

var _ = Describe("The local key", Label(testsupport.Unit, testsupport.Req(26)), func() {
	It("is generated once, owner-readable, and read back as the same key", func(ctx SpecContext) {
		path := filepath.Join(GinkgoT().TempDir(), "keys", "signing.pem")
		first, err := keys.OpenLocal(path)
		Expect(err).NotTo(HaveOccurred())
		info, err := os.Stat(path)
		Expect(err).NotTo(HaveOccurred())
		Expect(info.Mode().Perm()).To(Equal(os.FileMode(0o600)))
		again, err := keys.OpenLocal(path)
		Expect(err).NotTo(HaveOccurred())
		Expect(again.ID()).To(Equal(first.ID()))
		_, err = first.Sign(ctx, "another", []byte("x"))
		Expect(err).To(MatchError(keys.ErrUnknownKey))
	})

	It("is published in the JWKS under the kid tokens carry", func(ctx SpecContext) {
		local, err := keys.OpenLocal(filepath.Join(GinkgoT().TempDir(), "signing.pem"))
		Expect(err).NotTo(HaveOccurred())
		pub, err := local.PublicKeys(ctx)
		Expect(err).NotTo(HaveOccurred())
		doc, err := keys.JWKS(pub)
		Expect(err).NotTo(HaveOccurred())
		var set struct {
			Keys []map[string]string `json:"keys"`
		}
		Expect(json.Unmarshal(doc, &set)).To(Succeed())
		Expect(set.Keys).To(HaveLen(1))
		Expect(set.Keys[0]).To(HaveKeyWithValue("kid", local.ID()))
		Expect(set.Keys[0]).To(HaveKeyWithValue("kty", "EC"))
		Expect(set.Keys[0]).To(HaveKeyWithValue("crv", "P-256"))
		Expect(set.Keys[0]).To(HaveKeyWithValue("alg", "ES256"))
		Expect(set.Keys[0]["x"]).To(HaveLen(43))
		Expect(set.Keys[0]["y"]).To(HaveLen(43))
	})
})
