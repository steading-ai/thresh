package provision

import (
	"slices"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/kms"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
)

// Endpoints are the service endpoints to provision against, as URLs.
type Endpoints struct {
	DynamoDB, SQS, S3 string
	// JobS3 is the S3 endpoint of the buckets jobs reach; S3 when empty.
	JobS3 string
	// KMS is the KMS endpoint; with none, provisioning makes no keys.
	KMS string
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
	s3At := func(endpoint string) *s3.Client {
		return s3.NewFromConfig(cfg, func(o *s3.Options) {
			o.BaseEndpoint = aws.String(endpoint)
			o.UsePathStyle = true
		})
	}
	c := Clients{
		DynamoDB: dynamodb.NewFromConfig(cfg, func(o *dynamodb.Options) { o.BaseEndpoint = aws.String(e.DynamoDB) }),
		SQS:      sqs.NewFromConfig(cfg, func(o *sqs.Options) { o.BaseEndpoint = aws.String(e.SQS) }),
		S3:       s3At(e.S3),
	}
	if e.JobS3 != "" {
		c.JobS3 = s3At(e.JobS3)
	}
	if e.KMS != "" {
		c.KMS = kms.NewFromConfig(cfg, func(o *kms.Options) { o.BaseEndpoint = aws.String(e.KMS) })
	}
	return c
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
