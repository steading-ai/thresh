package provision

import (
	"slices"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
)

// Endpoints are the service endpoints to provision against, as URLs.
type Endpoints struct {
	DynamoDB, SQS, S3 string
}

// Credentials are a static key pair and region for the clients.
type Credentials struct {
	AccessKeyID, SecretAccessKey, Region string
}

// NewClients builds the clients for e, signed with cr. S3 uses path-style
// addresses, because an emulator on a loopback port has no bucket
// hostnames.
func NewClients(e Endpoints, cr Credentials) Clients {
	cfg := aws.Config{
		Region:      cr.Region,
		Credentials: credentials.NewStaticCredentialsProvider(cr.AccessKeyID, cr.SecretAccessKey, ""),
	}
	return Clients{
		DynamoDB: dynamodb.NewFromConfig(cfg, func(o *dynamodb.Options) { o.BaseEndpoint = aws.String(e.DynamoDB) }),
		SQS:      sqs.NewFromConfig(cfg, func(o *sqs.Options) { o.BaseEndpoint = aws.String(e.SQS) }),
		S3: s3.NewFromConfig(cfg, func(o *s3.Options) {
			o.BaseEndpoint = aws.String(e.S3)
			o.UsePathStyle = true
		}),
	}
}

// tableWait bounds how long Run waits for a new table to become active.
const tableWait = 2 * time.Minute

func sortedKeys(m map[string]bool) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}
