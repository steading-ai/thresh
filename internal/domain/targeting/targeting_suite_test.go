package targeting_test

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func TestTargeting(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Targeting Suite")
}
