package cancel_test

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func TestCancel(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Cancel Suite")
}
