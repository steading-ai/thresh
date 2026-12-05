package main

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func TestLambdazip(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Lambdazip Suite")
}
