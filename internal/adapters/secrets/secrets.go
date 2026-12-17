// Package secrets keeps secret values as SSM Parameter Store SecureString
// standard parameters, encrypted with the account's aws/ssm key
// (docs/security.md "Secrets"). It implements secret.Values.
package secrets

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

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
	GetParametersByPath(ctx context.Context, in *ssm.GetParametersByPathInput, opts ...func(*ssm.Options)) (*ssm.GetParametersByPathOutput, error)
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

// ClusterKeys lists the keys of cluster id's secrets, from their
// parameters' names, without reading a value: config.Secrets.
func (s Store) ClusterKeys(ctx context.Context, id string) ([]string, error) {
	return s.keys(ctx, secret.Scope{Kind: secret.Cluster, ID: id})
}

// PipelineKeys lists the keys of pipeline id's secrets as ClusterKeys
// does: config.Secrets.
func (s Store) PipelineKeys(ctx context.Context, id string) ([]string, error) {
	return s.keys(ctx, secret.Scope{Kind: secret.Pipeline, ID: id})
}

// keys lists the keys of scope's secrets, from their parameters' names.
func (s Store) keys(ctx context.Context, scope secret.Scope) ([]string, error) {
	prefix := secret.Name(scope, "")
	var keys []string
	p := ssm.NewGetParametersByPathPaginator(s.SSM, &ssm.GetParametersByPathInput{
		Path: aws.String(strings.TrimSuffix(prefix, "/")), WithDecryption: aws.Bool(false),
	})
	for p.HasMorePages() {
		page, err := p.NextPage(ctx)
		if err != nil {
			return nil, fmt.Errorf("secrets: list %s: %w", prefix, err)
		}
		for _, param := range page.Parameters {
			keys = append(keys, strings.TrimPrefix(aws.ToString(param.Name), prefix))
		}
	}
	slices.Sort(keys)
	return keys, nil
}
