package nativecli

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func TestNativeCLI(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Native CLI Suite")
}
