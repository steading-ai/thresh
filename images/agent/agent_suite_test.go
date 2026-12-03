package agent_test

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func TestAgentImage(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Agent Image Suite")
}
