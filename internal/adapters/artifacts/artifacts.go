// Package artifacts keeps artifact objects in an S3 bucket and presigns
// their uploads and downloads, for artifact.Storage
// (docs/specs/009-artifacts.md "artifacts.storage.upload" and
// "artifacts.storage.download").
package artifacts

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"

	"github.com/steading-ai/thresh/internal/domain/artifact"
)

// MaxExpiry is the longest a presigned URL lasts (docs/security.md
// "Artifact URLs").
const MaxExpiry = time.Hour

// API is what Storage calls of the S3 client.
type API interface {
	CreateMultipartUpload(ctx context.Context, in *s3.CreateMultipartUploadInput, opts ...func(*s3.Options)) (*s3.CreateMultipartUploadOutput, error)
	CompleteMultipartUpload(ctx context.Context, in *s3.CompleteMultipartUploadInput, opts ...func(*s3.Options)) (*s3.CompleteMultipartUploadOutput, error)
	AbortMultipartUpload(ctx context.Context, in *s3.AbortMultipartUploadInput, opts ...func(*s3.Options)) (*s3.AbortMultipartUploadOutput, error)
	HeadObject(ctx context.Context, in *s3.HeadObjectInput, opts ...func(*s3.Options)) (*s3.HeadObjectOutput, error)
}

// Storage keeps artifact objects in one bucket: artifact.Storage.
type Storage struct {
	API API
	// Presign signs URLs for the endpoint that environments reach the
	// bucket at.
	Presign *s3.PresignClient
	Bucket  string
	// Expiry is how long each presigned URL lasts, at most MaxExpiry.
	Expiry time.Duration
}

var _ artifact.Storage = Storage{}

// Open returns the storage in bucket name, with the AWS configuration
// the environment gives. pathStyle addresses the bucket by path rather
// than by host name, as an S3 emulator on a plain host name needs.
// endpoint, when set, is the S3 endpoint presigned URLs name, for an
// environment that reaches S3 by another address than the control plane.
func Open(ctx context.Context, name string, pathStyle bool, endpoint string, expiry time.Duration) (Storage, error) {
	if expiry <= 0 || expiry > MaxExpiry {
		return Storage{}, fmt.Errorf("artifacts: a URL's expiry must be positive and at most %s", MaxExpiry)
	}
	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		return Storage{}, fmt.Errorf("artifacts: AWS configuration: %w", err)
	}
	client := s3.NewFromConfig(cfg, func(o *s3.Options) { o.UsePathStyle = pathStyle })
	signing := client
	if endpoint != "" {
		signing = s3.NewFromConfig(cfg, func(o *s3.Options) {
			o.UsePathStyle = pathStyle
			o.BaseEndpoint = aws.String(endpoint)
		})
	}
	return Storage{API: client, Presign: s3.NewPresignClient(signing), Bucket: name, Expiry: expiry}, nil
}

// PostForm implements artifact.Storage with a POST policy that admits
// exactly key, contentType and size bytes
// (https://docs.aws.amazon.com/AmazonS3/latest/API/sigv4-HTTPPOSTConstructPolicy.html).
func (s Storage) PostForm(ctx context.Context, key, contentType string, size int64) (artifact.Form, error) {
	conditions := []any{[]any{"content-length-range", size, size}}
	if contentType != "" {
		conditions = append(conditions, map[string]string{"Content-Type": contentType})
	}
	out, err := s.Presign.PresignPostObject(ctx, &s3.PutObjectInput{Bucket: aws.String(s.Bucket), Key: aws.String(key)},
		func(o *s3.PresignPostOptions) {
			o.Expires = s.Expiry
			o.Conditions = conditions
		})
	if err != nil {
		return artifact.Form{}, fmt.Errorf("artifacts: presigning the form for %s: %w", key, err)
	}
	if contentType != "" {
		out.Values["Content-Type"] = contentType
	}
	return artifact.Form{URL: out.URL, Fields: out.Values}, nil
}

// CreateMultipart implements artifact.Storage.
func (s Storage) CreateMultipart(ctx context.Context, key, contentType string) (string, error) {
	in := &s3.CreateMultipartUploadInput{Bucket: aws.String(s.Bucket), Key: aws.String(key)}
	if contentType != "" {
		in.ContentType = aws.String(contentType)
	}
	out, err := s.API.CreateMultipartUpload(ctx, in)
	if err != nil {
		return "", fmt.Errorf("artifacts: starting the upload of %s: %w", key, err)
	}
	return aws.ToString(out.UploadId), nil
}

// PartURL implements artifact.Storage. The URL signs the part's
// Content-Length, so S3 refuses a PUT of any other length.
func (s Storage) PartURL(ctx context.Context, key, uploadID string, part int, size int64) (string, error) {
	req, err := s.Presign.PresignUploadPart(ctx, &s3.UploadPartInput{
		Bucket: aws.String(s.Bucket), Key: aws.String(key), UploadId: aws.String(uploadID), PartNumber: aws.Int32(int32(part)),
		ContentLength: aws.Int64(size),
	}, s3.WithPresignExpires(s.Expiry))
	if err != nil {
		return "", fmt.Errorf("artifacts: presigning part %d of %s: %w", part, key, err)
	}
	return req.URL, nil
}

// Complete implements artifact.Storage.
func (s Storage) Complete(ctx context.Context, key, uploadID string, parts []artifact.Part) error {
	done := make([]types.CompletedPart, len(parts))
	for i, p := range parts {
		done[i] = types.CompletedPart{PartNumber: aws.Int32(int32(p.Number)), ETag: aws.String(p.ETag)}
	}
	_, err := s.API.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
		Bucket: aws.String(s.Bucket), Key: aws.String(key), UploadId: aws.String(uploadID),
		MultipartUpload: &types.CompletedMultipartUpload{Parts: done},
	})
	if noUpload(err) {
		return fmt.Errorf("artifacts: completing %s: %w", key, artifact.ErrNoUpload)
	}
	if err != nil {
		return fmt.Errorf("artifacts: completing %s: %w", key, err)
	}
	return nil
}

// Abort implements artifact.Storage.
func (s Storage) Abort(ctx context.Context, key, uploadID string) error {
	_, err := s.API.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{
		Bucket: aws.String(s.Bucket), Key: aws.String(key), UploadId: aws.String(uploadID),
	})
	if err != nil && !noUpload(err) {
		return fmt.Errorf("artifacts: aborting %s: %w", key, err)
	}
	return nil
}

// Size implements artifact.Storage.
func (s Storage) Size(ctx context.Context, key string) (int64, error) {
	out, err := s.API.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(s.Bucket), Key: aws.String(key)})
	var nf *types.NotFound
	if errors.As(err, &nf) {
		return 0, fmt.Errorf("artifacts: no object %s: %w", key, artifact.ErrNotFound)
	}
	if err != nil {
		return 0, fmt.Errorf("artifacts: reading the size of %s: %w", key, err)
	}
	return aws.ToInt64(out.ContentLength), nil
}

// GetURL implements artifact.Storage.
func (s Storage) GetURL(ctx context.Context, key string) (string, error) {
	req, err := s.Presign.PresignGetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(s.Bucket), Key: aws.String(key)},
		s3.WithPresignExpires(s.Expiry))
	if err != nil {
		return "", fmt.Errorf("artifacts: presigning the download of %s: %w", key, err)
	}
	return req.URL, nil
}

// noUpload reports S3's answer for an upload that was completed or
// aborted (https://docs.aws.amazon.com/AmazonS3/latest/API/ErrorResponses.html).
func noUpload(err error) bool {
	var nsu *types.NoSuchUpload
	if errors.As(err, &nsu) {
		return true
	}
	var ae smithy.APIError
	return errors.As(err, &ae) && ae.ErrorCode() == "NoSuchUpload"
}
