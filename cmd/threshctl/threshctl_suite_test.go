package main

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func TestThreshctl(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Threshctl Command Suite")
}
