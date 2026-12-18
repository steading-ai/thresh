package kms

import (
	"context"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	awskms "github.com/aws/aws-sdk-go-v2/service/kms"
	"github.com/aws/aws-sdk-go-v2/service/kms/types"
)

// MACAPI is the part of the KMS client HashKeys calls.
type MACAPI interface {
	GenerateMac(ctx context.Context, in *awskms.GenerateMacInput, opts ...func(*awskms.Options)) (*awskms.GenerateMacOutput, error)
}

// HashLabel is the message whose MAC under a KMS HMAC key is the key
// HashKeys derives from it. A new label derives new keys, as a new KMS key
// does.
const HashLabel = "thresh idempotency request hash v1"

// HashKeys derives, from each KMS HMAC key ids names, the key the native
// API hashes idempotency requests under (docs/security.md, "Secrets"): the
// key's HMAC-SHA-256 of HashLabel. The KMS key's material never leaves
// KMS, nothing is stored, and every caller of the key derives the same
// key, so a cold start costs one GenerateMac per id.
func HashKeys(ctx context.Context, api MACAPI, ids ...string) ([][]byte, error) {
	out := make([][]byte, 0, len(ids))
	for _, id := range ids {
		mac, err := api.GenerateMac(ctx, &awskms.GenerateMacInput{
			KeyId:        aws.String(id),
			MacAlgorithm: types.MacAlgorithmSpecHmacSha256,
			Message:      []byte(HashLabel),
		})
		if err != nil {
			return nil, fmt.Errorf("kms: hash key from %s: %w", id, err)
		}
		if len(mac.Mac) == 0 {
			return nil, fmt.Errorf("kms: hash key from %s: KMS returned no MAC", id)
		}
		out = append(out, mac.Mac)
	}
	return out, nil
}

// OpenHashKeys is HashKeys with a client from the default AWS
// configuration.
func OpenHashKeys(ctx context.Context, ids ...string) ([][]byte, error) {
	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		return nil, fmt.Errorf("kms: AWS configuration: %w", err)
	}
	return HashKeys(ctx, awskms.NewFromConfig(cfg), ids...)
}
