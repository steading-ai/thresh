// Package workload assumes the job-runner role through STS for
// internal/creds/workload (docs/security.md "Workload identity").
package workload

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/aws/aws-sdk-go-v2/service/sts/types"

	"github.com/steading-ai/thresh/internal/creds/workload"
)

// API is the part of the STS client the adapter calls.
type API interface {
	AssumeRole(ctx context.Context, in *sts.AssumeRoleInput, opts ...func(*sts.Options)) (*sts.AssumeRoleOutput, error)
}

// STS implements workload.STS.
type STS struct {
	API API
}

var _ workload.STS = STS{}

// Open returns an STS using the AWS SDK's default configuration, which
// honours AWS_ENDPOINT_URL_STS.
func Open(ctx context.Context) (STS, error) {
	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		return STS{}, fmt.Errorf("workload: AWS configuration: %w", err)
	}
	return STS{API: sts.NewFromConfig(cfg)}, nil
}

// AssumeRole implements workload.STS. Its errors name the role and
// session, never a credential.
func (s STS) AssumeRole(ctx context.Context, r workload.Request) (workload.Session, error) {
	in := &sts.AssumeRoleInput{
		RoleArn:         aws.String(r.RoleARN),
		RoleSessionName: aws.String(r.SessionName),
		Policy:          aws.String(r.Policy),
		DurationSeconds: aws.Int32(int32(r.Duration.Seconds())), //nolint:gosec // at most workload.MaxDuration
	}
	for _, k := range slices.Sorted(maps.Keys(r.Tags)) {
		in.Tags = append(in.Tags, types.Tag{Key: aws.String(k), Value: aws.String(r.Tags[k])})
	}
	out, err := s.API.AssumeRole(ctx, in)
	if err != nil {
		return workload.Session{}, fmt.Errorf("workload: assume %s as %s: %w", r.RoleARN, r.SessionName, err)
	}
	c := out.Credentials
	if c == nil || c.AccessKeyId == nil || c.SecretAccessKey == nil || c.SessionToken == nil || c.Expiration == nil {
		return workload.Session{}, errors.New("workload: AssumeRole answered no credentials")
	}
	return workload.Session{
		AccessKeyID: *c.AccessKeyId, SecretAccessKey: *c.SecretAccessKey, SessionToken: *c.SessionToken, Expiration: *c.Expiration,
	}, nil
}
