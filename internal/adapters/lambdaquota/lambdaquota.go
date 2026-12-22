// Package lambdaquota reads an account's Lambda concurrency, which the
// load suite records with a run against a deployment, so its result says
// what capacity it ran against, and the backend a deployment's reactor
// provisions with, which the suite checks before it starts. It only reads.
package lambdaquota

import (
	"context"
	"errors"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/lambda"
)

// API is the part of the Lambda client Read and Backend call.
type API interface {
	GetAccountSettings(ctx context.Context, in *lambda.GetAccountSettingsInput, opts ...func(*lambda.Options)) (*lambda.GetAccountSettingsOutput, error)
	GetFunctionConfiguration(ctx context.Context, in *lambda.GetFunctionConfigurationInput, opts ...func(*lambda.Options)) (*lambda.GetFunctionConfigurationOutput, error)
}

// Concurrency is the account's Lambda concurrency in the client's Region
// (https://docs.aws.amazon.com/lambda/latest/api/API_AccountLimit.html).
type Concurrency struct {
	// Total is the most executions the account runs at once.
	Total int
	// Unreserved is what Total leaves once every function's reserved
	// concurrency is taken out.
	Unreserved int
}

// Open returns a Lambda client using the AWS SDK's default configuration.
func Open(ctx context.Context) (API, error) {
	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		return nil, fmt.Errorf("lambdaquota: AWS configuration: %w", err)
	}
	return lambda.NewFromConfig(cfg), nil
}

// Read reads the account's concurrency.
func Read(ctx context.Context, api API) (Concurrency, error) {
	out, err := api.GetAccountSettings(ctx, &lambda.GetAccountSettingsInput{})
	if err != nil {
		return Concurrency{}, fmt.Errorf("lambdaquota: GetAccountSettings: %w", err)
	}
	if out.AccountLimit == nil {
		return Concurrency{}, errors.New("lambdaquota: GetAccountSettings answered no account limit")
	}
	l := out.AccountLimit
	return Concurrency{Total: int(l.ConcurrentExecutions), Unreserved: int(aws.ToInt32(l.UnreservedConcurrentExecutions))}, nil
}

// Backend returns the THRESH_BACKEND the function named function runs
// with, the backend a deployment's reactor provisions with, or "" when
// it has none.
func Backend(ctx context.Context, api API, function string) (string, error) {
	out, err := api.GetFunctionConfiguration(ctx, &lambda.GetFunctionConfigurationInput{FunctionName: aws.String(function)})
	if err != nil {
		return "", fmt.Errorf("lambdaquota: GetFunctionConfiguration %s: %w", function, err)
	}
	if out.Environment == nil {
		return "", nil
	}
	return out.Environment.Variables["THRESH_BACKEND"], nil
}
