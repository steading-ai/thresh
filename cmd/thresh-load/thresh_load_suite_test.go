package main

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func TestThreshLoad(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Load Driver Suite")
}
