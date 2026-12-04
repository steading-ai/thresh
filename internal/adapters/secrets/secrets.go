// Package secrets keeps secret values as SSM Parameter Store SecureString
// standard parameters, encrypted with the account's aws/ssm key
// (docs/security.md "Secrets"). It implements secret.Values.
package secrets

import (
	"context"
	"errors"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/ssm"
	"github.com/aws/aws-sdk-go-v2/service/ssm/types"

	"github.com/steading-ai/thresh/internal/domain/secret"
)

// API is the part of the SSM client the store calls.
type API interface {
	GetParameter(ctx context.Context, in *ssm.GetParameterInput, opts ...func(*ssm.Options)) (*ssm.GetParameterOutput, error)
	PutParameter(ctx context.Context, in *ssm.PutParameterInput, opts ...func(*ssm.Options)) (*ssm.PutParameterOutput, error)
	DeleteParameter(ctx context.Context, in *ssm.DeleteParameterInput, opts ...func(*ssm.Options)) (*ssm.DeleteParameterOutput, error)
}

// Store implements secret.Values on SSM. It holds no value beyond the
// call that read it.
type Store struct {
	SSM API
}

var _ secret.Values = Store{}

// Open returns a store using the AWS SDK's default configuration, which
// honours AWS_ENDPOINT_URL_SSM.
func Open(ctx context.Context) (Store, error) {
	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		return Store{}, fmt.Errorf("secrets: AWS configuration: %w", err)
	}
	return Store{SSM: ssm.NewFromConfig(cfg)}, nil
}

// Get implements secret.Values, decrypting the value. Errors name the
// parameter, never its value.
func (s Store) Get(ctx context.Context, name string) (string, error) {
	out, err := s.SSM.GetParameter(ctx, &ssm.GetParameterInput{Name: aws.String(name), WithDecryption: aws.Bool(true)})
	var missing *types.ParameterNotFound
	if errors.As(err, &missing) {
		return "", fmt.Errorf("secrets: %s: %w", name, secret.ErrNotFound)
	}
	if err != nil {
		return "", fmt.Errorf("secrets: get %s: %w", name, err)
	}
	if out.Parameter == nil || out.Parameter.Value == nil {
		return "", fmt.Errorf("secrets: get %s: no value", name)
	}
	return *out.Parameter.Value, nil
}

// Put implements secret.Values.
func (s Store) Put(ctx context.Context, name, value string) error {
	_, err := s.SSM.PutParameter(ctx, &ssm.PutParameterInput{
		Name: aws.String(name), Value: aws.String(value),
		Type: types.ParameterTypeSecureString, Tier: types.ParameterTierStandard, Overwrite: aws.Bool(true),
	})
	if err != nil {
		return fmt.Errorf("secrets: put %s: %w", name, err)
	}
	return nil
}

// Create implements secret.Values.
func (s Store) Create(ctx context.Context, name, value string) error {
	_, err := s.SSM.PutParameter(ctx, &ssm.PutParameterInput{
		Name: aws.String(name), Value: aws.String(value),
		Type: types.ParameterTypeSecureString, Tier: types.ParameterTierStandard, Overwrite: aws.Bool(false),
	})
	var exists *types.ParameterAlreadyExists
	if errors.As(err, &exists) {
		return fmt.Errorf("secrets: %s: %w", name, secret.ErrExists)
	}
	if err != nil {
		return fmt.Errorf("secrets: create %s: %w", name, err)
	}
	return nil
}

// Delete implements secret.Values.
func (s Store) Delete(ctx context.Context, name string) error {
	_, err := s.SSM.DeleteParameter(ctx, &ssm.DeleteParameterInput{Name: aws.String(name)})
	var missing *types.ParameterNotFound
	if err != nil && !errors.As(err, &missing) {
		return fmt.Errorf("secrets: delete %s: %w", name, err)
	}
	return nil
}
