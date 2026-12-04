package provision_test

import (
	"context"
	"errors"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/adapters/provision"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// lifecycles records the lifecycle configurations put, answering err.
type lifecycles struct {
	put []*s3.PutBucketLifecycleConfigurationInput
	err error
}

func (l *lifecycles) PutBucketLifecycleConfiguration(_ context.Context, in *s3.PutBucketLifecycleConfigurationInput, _ ...func(*s3.Options)) (*s3.PutBucketLifecycleConfigurationOutput, error) {
	l.put = append(l.put, in)
	return &s3.PutBucketLifecycleConfigurationOutput{}, l.err
}

var _ = Describe("the store bucket's lifecycle", Label(testsupport.Unit, testsupport.Req(10), testsupport.Op("logs.chunk.upload")), func() {
	BeforeEach(testsupport.ForbidNetwork)

	It("expires tagged log chunks after the days defs gives, and aborts incomplete uploads", func() {
		rules := provision.Lifecycle(defs.Store)
		Expect(rules).To(HaveLen(2))
		chunks, aborts := rules[0], rules[1]
		Expect(aws.ToString(chunks.Filter.Tag.Key)).To(Equal(defs.LogChunks.TagKey))
		Expect(aws.ToString(chunks.Filter.Tag.Value)).To(Equal(defs.LogChunks.TagValue))
		Expect(aws.ToInt32(chunks.Expiration.Days)).To(Equal(int32(defs.LogChunks.Days)))
		Expect(chunks.AbortIncompleteMultipartUpload).To(BeNil())
		Expect(aws.ToString(aborts.Filter.Prefix)).To(BeEmpty(), "every upload in the bucket")
		Expect(aws.ToInt32(aborts.AbortIncompleteMultipartUpload.DaysAfterInitiation)).To(Equal(int32(defs.Store.AbortUploadsAfter)))
		Expect(aborts.Expiration).To(BeNil())
	})

	It("puts the rules on the bucket, and puts none for a bucket with none", func(ctx SpecContext) {
		api := &lifecycles{}
		Expect(provision.Expire(ctx, api, defs.Store)).To(Succeed())
		Expect(api.put).To(HaveLen(1))
		Expect(aws.ToString(api.put[0].Bucket)).To(Equal(defs.Store.Name))
		Expect(api.put[0].LifecycleConfiguration.Rules).To(HaveLen(2))
		Expect(provision.Expire(ctx, api, defs.Bucket{Name: "plain"})).To(Succeed())
		Expect(api.put).To(HaveLen(1))
	})

	It("leaves an S3 that doesn't implement lifecycles without them, and fails on any other error", func(ctx SpecContext) {
		Expect(provision.Expire(ctx, &lifecycles{err: &smithy.GenericAPIError{Code: "NotImplemented"}}, defs.Store)).To(Succeed())
		Expect(provision.Expire(ctx, &lifecycles{err: &smithy.GenericAPIError{Code: "AccessDenied"}}, defs.Store)).To(MatchError(ContainSubstring("AccessDenied")))
		Expect(provision.Expire(ctx, &lifecycles{err: errors.New("network down")}, defs.Store)).To(MatchError("network down"))
	})
})
