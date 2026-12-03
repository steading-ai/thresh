package local_test

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

func TestLocal(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Local Backend Suite")
}

var endpoints devstack.Endpoints

// Ginkgo skips BeforeSuite when the label filter selects no spec, so unit
// runs start no stack.
var _ = BeforeSuite(func(ctx SpecContext) {
	endpoints = stack.Use(ctx)
}, NodeTimeout(5*60e9))
