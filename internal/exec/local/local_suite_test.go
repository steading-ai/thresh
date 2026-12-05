package local_test

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

func TestLocal(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Local Backend Suite")
}

var endpoints devstack.Endpoints

// The integration specs share one stack; a run whose label filter selects
// only unit specs starts none.
var _ = BeforeSuite(func(ctx SpecContext) {
	if !Label(testsupport.Integration).MatchesLabelFilter(GinkgoLabelFilter()) {
		return
	}
	endpoints = stack.Use(ctx)
}, NodeTimeout(5*60e9))
