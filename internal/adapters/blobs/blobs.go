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
	"github.com/aws/aws-sdk-go-v2/config"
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
	CreateMultipartUpload(ctx context.Context, in *s3.CreateMultipartUploadInput, opts ...func(*s3.Options)) (*s3.CreateMultipartUploadOutput, error)
	UploadPart(ctx context.Context, in *s3.UploadPartInput, opts ...func(*s3.Options)) (*s3.UploadPartOutput, error)
	CompleteMultipartUpload(ctx context.Context, in *s3.CompleteMultipartUploadInput, opts ...func(*s3.Options)) (*s3.CompleteMultipartUploadOutput, error)
	AbortMultipartUpload(ctx context.Context, in *s3.AbortMultipartUploadInput, opts ...func(*s3.Options)) (*s3.AbortMultipartUploadOutput, error)
	PutObjectTagging(ctx context.Context, in *s3.PutObjectTaggingInput, opts ...func(*s3.Options)) (*s3.PutObjectTaggingOutput, error)
}

// Bucket keeps objects in one bucket: logs.Blobs.
type Bucket struct {
	API  API
	Name string
	// CreateTagging, when set, is the tag set Create gives each object, as
	// PutObject's Tagging header takes it.
	CreateTagging string
}

var _ logs.Blobs = Bucket{}

// Open returns the bucket named name, with the AWS configuration the
// environment gives. pathStyle addresses it by path rather than by host
// name, as an S3 emulator on a plain host name needs.
func Open(ctx context.Context, name string, pathStyle bool, createTagging string) (Bucket, error) {
	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		return Bucket{}, fmt.Errorf("blobs: AWS configuration: %w", err)
	}
	client := s3.NewFromConfig(cfg, func(o *s3.Options) { o.UsePathStyle = pathStyle })
	return Bucket{API: client, Name: name, CreateTagging: createTagging}, nil
}

// Create implements logs.Blobs with a conditional write, If-None-Match: *
// (https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html).
func (b Bucket) Create(ctx context.Context, key string, body []byte) error {
	_, err := b.API.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(b.Name), Key: aws.String(key), Body: bytes.NewReader(body), IfNoneMatch: aws.String("*"),
		Tagging: tagging(b.CreateTagging),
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

func tagging(t string) *string {
	if t == "" {
		return nil
	}
	return aws.String(t)
}

// Put implements logs.Blobs.
func (b Bucket) Put(ctx context.Context, key string, body []byte) error {
	_, err := b.API.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(b.Name), Key: aws.String(key), Body: bytes.NewReader(body)})
	if err != nil {
		return fmt.Errorf("blobs: put %s: %w", key, err)
	}
	return nil
}

// Tag replaces the tags of the object at key with the one tag name=value.
func (b Bucket) Tag(ctx context.Context, key, name, value string) error {
	_, err := b.API.PutObjectTagging(ctx, &s3.PutObjectTaggingInput{
		Bucket: aws.String(b.Name), Key: aws.String(key),
		Tagging: &types.Tagging{TagSet: []types.Tag{{Key: aws.String(name), Value: aws.String(value)}}},
	})
	if err != nil {
		return fmt.Errorf("blobs: tag %s: %w", key, err)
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

// PartSize is the size of each part of a multipart upload but the last,
// and the most of an upload Upload holds at once. S3 takes parts of 5 MiB
// to 5 GiB, up to 10,000 of them
// (https://docs.aws.amazon.com/AmazonS3/latest/userguide/qfacts.html), so
// an object may be up to about 78 GiB.
const PartSize = 8 << 20

// Upload implements logs.Blobs: an object of at most PartSize is one
// PutObject, and a larger one a multipart upload, which S3 assembles only
// when it completes and which is aborted when write fails.
func (b Bucket) Upload(ctx context.Context, key string, write func(io.Writer) error) error {
	u := &upload{ctx: ctx, b: b, key: key, buf: make([]byte, 0, PartSize)}
	err := write(u)
	if err == nil {
		err = u.complete()
	}
	if err != nil && u.id != nil {
		_, abort := b.API.AbortMultipartUpload(context.WithoutCancel(ctx), &s3.AbortMultipartUploadInput{Bucket: aws.String(b.Name), Key: aws.String(key), UploadId: u.id})
		err = errors.Join(err, abort)
	}
	if err != nil {
		return fmt.Errorf("blobs: upload %s: %w", key, err)
	}
	return nil
}

// upload is one Upload's writer: it fills a part and sends it once full.
type upload struct {
	ctx   context.Context
	b     Bucket
	key   string
	buf   []byte
	id    *string
	parts []types.CompletedPart
}

func (u *upload) Write(p []byte) (int, error) {
	n := len(p)
	for len(p) > 0 {
		take := min(len(p), PartSize-len(u.buf))
		u.buf = append(u.buf, p[:take]...)
		p = p[take:]
		if len(u.buf) == PartSize {
			if err := u.send(); err != nil {
				return n - len(p), err
			}
		}
	}
	return n, nil
}

// send uploads the part held, starting the multipart upload first if
// this is its first part. The upload names CRC32, the checksum the SDK
// sends with each part, so S3 holds each part to the checksum Complete
// names for it
// (https://docs.aws.amazon.com/AmazonS3/latest/userguide/checking-object-integrity.html).
func (u *upload) send() error {
	if u.id == nil {
		out, err := u.b.API.CreateMultipartUpload(u.ctx, &s3.CreateMultipartUploadInput{
			Bucket: aws.String(u.b.Name), Key: aws.String(u.key), ChecksumAlgorithm: types.ChecksumAlgorithmCrc32,
		})
		if err != nil {
			return err
		}
		u.id = out.UploadId
	}
	number := int32(len(u.parts) + 1)
	out, err := u.b.API.UploadPart(u.ctx, &s3.UploadPartInput{
		Bucket: aws.String(u.b.Name), Key: aws.String(u.key), UploadId: u.id, PartNumber: aws.Int32(number), Body: bytes.NewReader(u.buf),
		ChecksumAlgorithm: types.ChecksumAlgorithmCrc32,
	})
	if err != nil {
		return err
	}
	u.parts = append(u.parts, types.CompletedPart{ETag: out.ETag, PartNumber: aws.Int32(number), ChecksumCRC32: out.ChecksumCRC32})
	u.buf = u.buf[:0]
	return nil
}

// complete writes what is held: as the whole object when no part has
// gone, else as the last part, and then completes the upload.
func (u *upload) complete() error {
	if u.id == nil {
		_, err := u.b.API.PutObject(u.ctx, &s3.PutObjectInput{Bucket: aws.String(u.b.Name), Key: aws.String(u.key), Body: bytes.NewReader(u.buf)})
		return err
	}
	if len(u.buf) > 0 {
		if err := u.send(); err != nil {
			return err
		}
	}
	_, err := u.b.API.CompleteMultipartUpload(u.ctx, &s3.CompleteMultipartUploadInput{
		Bucket: aws.String(u.b.Name), Key: aws.String(u.key), UploadId: u.id,
		MultipartUpload: &types.CompletedMultipartUpload{Parts: u.parts},
	})
	return err
}
