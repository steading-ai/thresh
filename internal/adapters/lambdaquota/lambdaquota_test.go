package lambdaquota_test

import (
	"context"
	"errors"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/lambda"
	"github.com/aws/aws-sdk-go-v2/service/lambda/types"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/adapters/lambdaquota"
	"github.com/steading-ai/thresh/internal/testsupport"
)

type settings struct {
	out *lambda.GetAccountSettingsOutput
	fn  *lambda.GetFunctionConfigurationOutput
	err error
	// asked is the function GetFunctionConfiguration was asked for.
	asked *string
}

func (s settings) GetFunctionConfiguration(_ context.Context, in *lambda.GetFunctionConfigurationInput, _ ...func(*lambda.Options)) (*lambda.GetFunctionConfigurationOutput, error) {
	if s.asked != nil {
		*s.asked = aws.ToString(in.FunctionName)
	}
	return s.fn, s.err
}

func (s settings) GetAccountSettings(context.Context, *lambda.GetAccountSettingsInput, ...func(*lambda.Options)) (*lambda.GetAccountSettingsOutput, error) {
	return s.out, s.err
}

var _ = Describe("Reading the account's Lambda concurrency", Label(testsupport.Unit, testsupport.Req(36)), func() {
	BeforeEach(testsupport.ForbidNetwork)

	It("reads the total and the unreserved concurrency", func(ctx SpecContext) {
		c, err := lambdaquota.Read(ctx, settings{out: &lambda.GetAccountSettingsOutput{AccountLimit: &types.AccountLimit{ConcurrentExecutions: 1000, UnreservedConcurrentExecutions: aws.Int32(900)}}})
		Expect(err).NotTo(HaveOccurred())
		Expect(c).To(Equal(lambdaquota.Concurrency{Total: 1000, Unreserved: 900}))
	})

	It("fails on an answer with no account limit, and on a failed call", func(ctx SpecContext) {
		_, err := lambdaquota.Read(ctx, settings{out: &lambda.GetAccountSettingsOutput{}})
		Expect(err).To(MatchError(ContainSubstring("no account limit")))
		_, err = lambdaquota.Read(ctx, settings{err: errors.New("AccessDeniedException")})
		Expect(err).To(MatchError(ContainSubstring("AccessDeniedException")))
	})

	It("reads the backend a function runs with, and none from a function without one", func(ctx SpecContext) {
		var asked string
		b, err := lambdaquota.Backend(ctx, settings{asked: &asked, fn: &lambda.GetFunctionConfigurationOutput{Environment: &types.EnvironmentResponse{Variables: map[string]string{"THRESH_BACKEND": "fake"}}}}, "thresh-sandbox-reactor")
		Expect(err).NotTo(HaveOccurred())
		Expect(b).To(Equal("fake"))
		Expect(asked).To(Equal("thresh-sandbox-reactor"))
		b, err = lambdaquota.Backend(ctx, settings{fn: &lambda.GetFunctionConfigurationOutput{}}, "f")
		Expect(err).NotTo(HaveOccurred())
		Expect(b).To(BeEmpty())
		_, err = lambdaquota.Backend(ctx, settings{err: errors.New("ResourceNotFoundException")}, "f")
		Expect(err).To(MatchError(ContainSubstring("ResourceNotFoundException")))
	})
})
