package blobs_test

import (
	"crypto/rand"
	"encoding/hex"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/adapters/blobs"
	"github.com/steading-ai/thresh/internal/adapters/provision"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

var _ = Describe("The bucket against the stack", Ordered, Label(testsupport.Integration, testsupport.Req(10), testsupport.Op("logs.chunk.upload")), func() {
	var client *s3.Client

	BeforeAll(func(ctx SpecContext) {
		e := stack.Use(ctx)
		client = provision.NewClients(provision.Endpoints{DynamoDB: e.DynamoDB, SQS: e.SQS, S3: e.S3},
			provision.Credentials{AccessKeyID: devstack.AccessKeyID, SecretAccessKey: devstack.SecretAccessKey, Region: devstack.Region}).S3
	})

	It("tags each object Create writes with the log-chunk expiry's tag, and no object Put or Upload writes", func(ctx SpecContext) {
		b := blobs.Bucket{API: client, Name: defs.Store.Name, CreateTagging: defs.LogChunks.Tagging()}
		id := make([]byte, 8)
		_, _ = rand.Read(id)
		chunk := "logs/" + hex.EncodeToString(id) + "/chunks/0000000001.gz"
		log := "logs/" + hex.EncodeToString(id) + ".log.gz"
		Expect(b.Create(ctx, chunk, []byte("chunk"))).To(Succeed())
		Expect(b.Put(ctx, log, []byte("log"))).To(Succeed())

		tags, err := client.GetObjectTagging(ctx, &s3.GetObjectTaggingInput{Bucket: aws.String(b.Name), Key: aws.String(chunk)})
		Expect(err).NotTo(HaveOccurred())
		Expect(tags.TagSet).To(HaveLen(1))
		Expect(aws.ToString(tags.TagSet[0].Key)).To(Equal(defs.LogChunks.TagKey))
		Expect(aws.ToString(tags.TagSet[0].Value)).To(Equal(defs.LogChunks.TagValue))

		tags, err = client.GetObjectTagging(ctx, &s3.GetObjectTaggingInput{Bucket: aws.String(b.Name), Key: aws.String(log)})
		Expect(err).NotTo(HaveOccurred())
		Expect(tags.TagSet).To(BeEmpty(), "a compacted log isn't a chunk and doesn't expire with them")
	})
})
