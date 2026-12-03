package defs_test

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func TestDefs(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Defs Suite")
}
