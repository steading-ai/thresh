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

// The integration specs share one stack. A filter that takes unit specs
// and refuses integration ones, such as test:unit's, starts none; any
// other starts it, since a compound filter such as
// "integration && req:R27" can select integration specs that the bare
// label doesn't match.
var _ = BeforeSuite(func(ctx SpecContext) {
	filter := GinkgoLabelFilter()
	if Label(testsupport.Unit).MatchesLabelFilter(filter) && !Label(testsupport.Integration).MatchesLabelFilter(filter) {
		return
	}
	endpoints = stack.Use(ctx)
}, NodeTimeout(5*60e9))
