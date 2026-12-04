package sqs_test

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func TestSQSShim(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "SQS Shim Suite")
}
