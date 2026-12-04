package main

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func TestThreshDev(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Thresh Dev Suite")
}
