package devroute_test

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func TestDevroute(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Devroute Suite")
}
