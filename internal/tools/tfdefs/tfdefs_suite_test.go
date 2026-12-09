package main

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func TestTfdefs(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Tfdefs Suite")
}
