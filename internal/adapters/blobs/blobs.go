// Package blobs keeps objects in an S3 bucket, for logs.Blobs
// (docs/adr/0008-log-storage.md).
package blobs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"

	"github.com/steading-ai/thresh/internal/domain/logs"
)

// API is what Bucket calls of the S3 client.
type API interface {
	PutObject(ctx context.Context, in *s3.PutObjectInput, opts ...func(*s3.Options)) (*s3.PutObjectOutput, error)
	GetObject(ctx context.Context, in *s3.GetObjectInput, opts ...func(*s3.Options)) (*s3.GetObjectOutput, error)
}

// Bucket keeps objects in one bucket: logs.Blobs.
type Bucket struct {
	API  API
	Name string
}

var _ logs.Blobs = Bucket{}

// Create implements logs.Blobs with a conditional write, If-None-Match: *
// (https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html).
func (b Bucket) Create(ctx context.Context, key string, body []byte) error {
	_, err := b.API.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(b.Name), Key: aws.String(key), Body: bytes.NewReader(body), IfNoneMatch: aws.String("*"),
	})
	switch status(err) {
	case http.StatusPreconditionFailed:
		return fmt.Errorf("blobs: %s: %w", key, logs.ErrExists)
	case http.StatusConflict:
		// Another conditional write to the key was in flight
		// (ConditionalRequestConflict); the caller tries again.
		return fmt.Errorf("blobs: %s: %w", key, logs.ErrBusy)
	}
	if err != nil {
		return fmt.Errorf("blobs: create %s: %w", key, err)
	}
	return nil
}

// Put implements logs.Blobs.
func (b Bucket) Put(ctx context.Context, key string, body []byte) error {
	_, err := b.API.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(b.Name), Key: aws.String(key), Body: bytes.NewReader(body)})
	if err != nil {
		return fmt.Errorf("blobs: put %s: %w", key, err)
	}
	return nil
}

// Get implements logs.Blobs.
func (b Bucket) Get(ctx context.Context, key string) ([]byte, error) {
	return b.get(ctx, key, nil)
}

// GetRange implements logs.Blobs.
func (b Bucket) GetRange(ctx context.Context, key string, first, last uint64) ([]byte, error) {
	return b.get(ctx, key, aws.String(fmt.Sprintf("bytes=%d-%d", first, last)))
}

func (b Bucket) get(ctx context.Context, key string, rng *string) ([]byte, error) {
	out, err := b.API.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(b.Name), Key: aws.String(key), Range: rng})
	var missing *types.NoSuchKey
	if errors.As(err, &missing) || status(err) == http.StatusNotFound {
		return nil, fmt.Errorf("blobs: %s: %w", key, logs.ErrNotFound)
	}
	if err != nil {
		return nil, fmt.Errorf("blobs: get %s: %w", key, err)
	}
	defer func() { _ = out.Body.Close() }()
	body, err := io.ReadAll(out.Body)
	if err != nil {
		return nil, fmt.Errorf("blobs: read %s: %w", key, err)
	}
	return body, nil
}

// status is the HTTP status of a failed S3 call, or 0.
func status(err error) int {
	var re *smithyhttp.ResponseError
	if errors.As(err, &re) {
		return re.HTTPStatusCode()
	}
	var ae smithy.APIError
	if errors.As(err, &ae) && ae.ErrorCode() == "PreconditionFailed" {
		return http.StatusPreconditionFailed
	}
	return 0
}
