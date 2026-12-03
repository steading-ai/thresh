package s3spike_test

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func TestS3spike(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "S3spike Suite")
}
