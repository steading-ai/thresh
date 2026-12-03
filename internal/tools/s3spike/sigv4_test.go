package s3spike_test

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/tools/s3spike"
)

var _ = Describe("the spike's SigV4 presigner", Label(testsupport.Unit, testsupport.Req(34), testsupport.Op("artifacts.storage.upload")), func() {
	BeforeEach(func() { testsupport.ForbidNetwork() })

	// The example in
	// https://docs.aws.amazon.com/AmazonS3/latest/API/sigv4-query-string-auth.html
	It("reproduces AWS's documented presigned GET", func() {
		u := s3spike.PresignExample("AKIAIOSFODNN7EXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", "us-east-1",
			"examplebucket.s3.amazonaws.com", "GET", "/test.txt",
			time.Date(2013, 5, 24, 0, 0, 0, 0, time.UTC), 86400*time.Second)
		Expect(u).To(HaveSuffix("X-Amz-Signature=aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404"))
	})
})
