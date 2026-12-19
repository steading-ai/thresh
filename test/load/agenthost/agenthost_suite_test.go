package agenthost_test

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func TestAgentHost(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Load Agent Host Suite")
}
