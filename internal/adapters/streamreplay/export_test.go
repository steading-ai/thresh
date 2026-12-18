package streamreplay

import (
	"context"

	"github.com/aws/aws-sdk-go-v2/service/lambda"

	"github.com/steading-ai/thresh/internal/shim/streams"
)

// LambdaAPI is what lambdaInvoker calls.
type LambdaAPI interface {
	Invoke(ctx context.Context, in *lambda.InvokeInput, opts ...func(*lambda.Options)) (*lambda.InvokeOutput, error)
}

// NewLambdaInvoker returns a lambdaInvoker over api.
func NewLambdaInvoker(api LambdaAPI, function string) streams.Invoker {
	return lambdaInvoker{api: api, function: function}
}

// EmptyPages is emptyPages.
const EmptyPages = emptyPages
