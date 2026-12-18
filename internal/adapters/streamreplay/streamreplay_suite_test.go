package streamreplay_test

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func TestStreamreplay(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Streamreplay Suite")
}
