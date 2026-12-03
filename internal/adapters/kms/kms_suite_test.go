package kms_test

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func TestKMS(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "KMS Suite")
}
