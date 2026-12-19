package lambdaquota_test

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func TestLambdaQuota(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Lambda Quota Suite")
}
