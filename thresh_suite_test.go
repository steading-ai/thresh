package thresh_test

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func TestThresh(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Thresh Suite")
}
