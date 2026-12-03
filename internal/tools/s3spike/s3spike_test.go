package s3spike_test

import (
	"context"
	"path/filepath"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/tools/s3spike"
)

// The chosen store's run, reproduced: the pinned agent uploads by every
// form Thresh can issue and downloads what it uploaded, and the store
// refuses what AWS refuses (docs/adr/0007-local-emulation.md "S3 store").
var _ = Describe("the chosen S3 store", Ordered, Label(testsupport.Integration, testsupport.Req(34)), func() {
	var result s3spike.Result

	BeforeAll(func(ctx context.Context) {
		image, err := s3spike.AgentImage(filepath.Join("..", "..", ".."))
		Expect(err).NotTo(HaveOccurred())
		c, ok := s3spike.Lookup(s3spike.Chosen)
		Expect(ok).To(BeTrue())
		result = s3spike.Run(ctx, c, image, GinkgoT().TempDir())
		Expect(result.StartErr).NotTo(HaveOccurred())
	}, NodeTimeout(8*60e9))

	for _, form := range s3spike.Forms {
		It("takes the agent's upload by "+string(form), Label(testsupport.Op("artifacts.storage.upload")), func() {
			for _, f := range result.Forms {
				if f.Form == form {
					Expect(f.Upload).To(BeTrue(), f.Log)
					return
				}
			}
			Fail("no result for " + string(form))
		})
	}

	It("serves each uploaded artifact back to the agent's download", Label(testsupport.Op("artifacts.storage.download")), func() {
		Expect(result.Forms).To(HaveLen(len(s3spike.Forms)))
		for _, f := range result.Forms {
			Expect(f.Download).To(BeTrue(), "%s: %s", f.Form, f.Log)
		}
	})

	It("refuses what AWS refuses", Label(testsupport.Op("artifacts.storage.upload")), func() {
		Expect(result.Refusals).NotTo(BeEmpty())
		for _, r := range result.Refusals {
			Expect(r.Refused).To(BeTrue(), "%s: %s", r.Name, r.Answer)
		}
	})
})
