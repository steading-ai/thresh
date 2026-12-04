package acquisition_test

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func TestAcquisition(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Acquisition Suite")
}
