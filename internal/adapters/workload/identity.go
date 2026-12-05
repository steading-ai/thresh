package workload

import (
	"context"
	"errors"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/feature/ec2/imds"
	"github.com/aws/aws-sdk-go-v2/service/sts"

	"github.com/steading-ai/thresh/internal/creds/workload"
)

// ErrNoCredentials means the AWS SDK's default chain found no
// credentials.
var ErrNoCredentials = errors.New("workload: no AWS credentials")

// Identity is who the AWS SDK's default credentials are.
type Identity struct {
	// ARN is the caller's ARN as STS names it; for a job's session,
	// arn:aws:sts::<account>:assumed-role/<role>/<workload.SessionName>.
	ARN string
	// Session is the credentials the chain resolved.
	Session workload.Session
}

// WhoAmI resolves the AWS SDK's default credentials, as a job's own
// tools do, and asks STS who they are. It never asks the instance
// metadata service, so an environment without credentials fails at once.
func WhoAmI(ctx context.Context) (Identity, error) {
	cfg, err := config.LoadDefaultConfig(ctx, config.WithEC2IMDSClientEnableState(imds.ClientDisabled))
	if err != nil {
		return Identity{}, fmt.Errorf("workload: AWS configuration: %w", err)
	}
	c, err := cfg.Credentials.Retrieve(ctx)
	if err != nil {
		return Identity{}, fmt.Errorf("%w: %w", ErrNoCredentials, err)
	}
	out, err := sts.NewFromConfig(cfg).GetCallerIdentity(ctx, &sts.GetCallerIdentityInput{})
	if err != nil {
		return Identity{}, fmt.Errorf("workload: GetCallerIdentity: %w", err)
	}
	return Identity{
		ARN:     aws.ToString(out.Arn),
		Session: workload.Session{AccessKeyID: c.AccessKeyID, SecretAccessKey: c.SecretAccessKey, SessionToken: c.SessionToken, Expiration: c.Expires},
	}, nil
}
