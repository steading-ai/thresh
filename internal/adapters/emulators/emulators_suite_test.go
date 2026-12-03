package emulators_test

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

func TestEmulators(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Emulators Suite")
}

var endpoints devstack.Endpoints

var _ = BeforeSuite(func(ctx SpecContext) {
	if !Label("integration").MatchesLabelFilter(GinkgoLabelFilter()) {
		return
	}
	endpoints = stack.Use(ctx)
}, NodeTimeout(5*60e9))

// awsConfig is the configuration every local client signs with.
func awsConfig() aws.Config {
	return aws.Config{
		Region:      devstack.Region,
		Credentials: credentials.NewStaticCredentialsProvider(devstack.AccessKeyID, devstack.SecretAccessKey, ""),
	}
}
