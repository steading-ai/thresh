package cond_test

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func TestCond(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Cond Suite")
}
