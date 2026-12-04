package blobs_test

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func TestBlobs(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Blobs Suite")
}
