package ami_test

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func TestEnvironmentImage(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Environment Image Suite")
}
