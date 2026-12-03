package main

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func TestLogcost(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Logcost Suite")
}
