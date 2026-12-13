package items_test

import (
	"github.com/aws/aws-lambda-go/events"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/capacity"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// streamImage converts an item into the image a stream record carries.
func streamImage(it store.Item) map[string]events.DynamoDBAttributeValue {
	GinkgoHelper()
	out := make(map[string]events.DynamoDBAttributeValue, len(it))
	for name, v := range it {
		out[name] = streamValue(v)
	}
	return out
}

func streamValue(v types.AttributeValue) events.DynamoDBAttributeValue {
	GinkgoHelper()
	switch v := v.(type) {
	case *types.AttributeValueMemberS:
		return events.NewStringAttribute(v.Value)
	case *types.AttributeValueMemberN:
		return events.NewNumberAttribute(v.Value)
	case *types.AttributeValueMemberBOOL:
		return events.NewBooleanAttribute(v.Value)
	case *types.AttributeValueMemberNULL:
		return events.NewNullAttribute()
	case *types.AttributeValueMemberB:
		return events.NewBinaryAttribute(v.Value)
	case *types.AttributeValueMemberSS:
		return events.NewStringSetAttribute(v.Value)
	case *types.AttributeValueMemberL:
		list := make([]events.DynamoDBAttributeValue, len(v.Value))
		for i, e := range v.Value {
			list[i] = streamValue(e)
		}
		return events.NewListAttribute(list)
	case *types.AttributeValueMemberM:
		return events.NewMapAttribute(streamImage(v.Value))
	}
	Fail("unexpected attribute type")
	return events.DynamoDBAttributeValue{}
}

var _ = Describe("the stream codec", Label(testsupport.Unit, testsupport.Req(20)), func() {
	It("decodes a pipeline upload as the upload without its pipeline", Label(testsupport.Req(8), testsupport.Op("pipeline.upload")), func() {
		it, err := items.Encode(items.Upload{
			JobID: "j1", UUID: "u1", BuildID: "b1", Digest: "d", Pipeline: []byte{1, 2}, State: build.UploadPending,
			AcceptedAt: "2026-12-04T00:00:00.000Z", Version: 1,
		})
		Expect(err).NotTo(HaveOccurred())
		key := items.UploadKey("j1", "u1")
		entity, v, err := items.DecodeStream(key.PK, key.SK, streamImage(it))
		Expect(err).NotTo(HaveOccurred())
		Expect(entity).To(Equal(items.EntityUpload))
		Expect(v).To(Equal(build.Upload{JobID: "j1", UUID: "u1", BuildID: "b1", State: build.UploadPending}))
		Expect(it).To(HaveKey("version"), "the reactor orders an entity's records by it")
	})

	It("decodes the global environment counter, and leaves the other counters undecoded", Label(testsupport.Req(17), testsupport.Req(23)), func() {
		image := map[string]events.DynamoDBAttributeValue{
			"pk": events.NewStringAttribute(items.GlobalCapacityKey.PK), "sk": events.NewStringAttribute(items.GlobalCapacityKey.SK),
			"in_use": events.NewNumberAttribute("2"), "limit": events.NewNumberAttribute("5"),
		}
		entity, v, err := items.DecodeStream(items.GlobalCapacityKey.PK, items.GlobalCapacityKey.SK, image)
		Expect(err).NotTo(HaveOccurred())
		Expect(entity).To(Equal(items.EntityCapacity))
		Expect(v).To(Equal(capacity.Global{InUse: 2, Limit: 5}))

		entity, _, err = items.DecodeStream("CAPACITY#QUEUE#q", "COUNTER", image)
		Expect(err).NotTo(HaveOccurred())
		Expect(entity).To(BeEmpty())
	})

	It("decodes an activity shard's count, from the shard its ID hashes to", Label(testsupport.Req(17), testsupport.Req(23)), func() {
		k := items.ActivityKey("01JBUILD")
		Expect(k).To(Equal(items.ActivityKey("01JBUILD")), "a build's creation and end count in one shard")
		Expect(k.SK).To(Equal("COUNTER"))
		Expect(k.PK).To(MatchRegexp(`^ACTIVITY#([0-9]|1[0-5])$`))
		image := map[string]events.DynamoDBAttributeValue{
			"pk": events.NewStringAttribute(k.PK), "sk": events.NewStringAttribute(k.SK), "count": events.NewNumberAttribute("3"),
		}
		entity, v, err := items.DecodeStream(k.PK, k.SK, image)
		Expect(err).NotTo(HaveOccurred())
		Expect(entity).To(Equal(items.EntityActivity))
		Expect(v).To(Equal(3))
	})

	It("decodes a job's stream image into the job written", func() {
		j := items.Job{
			ID: "j1", BuildID: "b1", StepID: "s1", Attempt: 1, State: "finished", Version: 6,
			PipelineID: "p1", Priority: 3, EnvID: "e1",
			Finish: &items.JobFinish{ExitStatus: "2", FinishedAt: "2026-12-03T00:00:00.000Z"},
		}
		it, err := items.Encode(j)
		Expect(err).NotTo(HaveOccurred())

		entity, v, err := items.DecodeStream("JOB#j1", "JOB", streamImage(it))
		Expect(err).NotTo(HaveOccurred())
		Expect(entity).To(Equal(items.EntityJob))
		Expect(v).To(Equal(j))
	})

	DescribeTable("decodes each entity's own item into its type",
		func(v items.Keyed, entity string) {
			it, err := items.Encode(v)
			Expect(err).NotTo(HaveOccurred())
			k := v.Key()
			got, decoded, err := items.DecodeStream(k.PK, k.SK, streamImage(it))
			Expect(err).NotTo(HaveOccurred())
			Expect(got).To(Equal(entity))
			Expect(decoded).To(Equal(v))
		},
		Entry("a build", items.Build{ID: "b1", PipelineID: "p1", Number: 4, State: "running", Version: 2}, items.EntityBuild),
		Entry("an environment", items.Environment{ID: "e1", JobID: "j1", State: "bound", Version: 3}, items.EntityEnvironment),
		Entry("an agent", items.Agent{ID: "a1", EnvID: "e1", Version: 1}, items.EntityAgent),
		Entry("a pipeline", items.Pipeline{ID: "p1", Slug: "web", Version: 1}, items.EntityPipeline),
	)

	It("decodes the organization's configuration to its spending limit and version", func() {
		image := map[string]events.DynamoDBAttributeValue{
			"pk": events.NewStringAttribute("ORG"), "sk": events.NewStringAttribute("CONFIG"),
			"spending_limit": events.NewNumberAttribute("2500000"), "version": events.NewNumberAttribute("3"),
		}
		entity, v, err := items.DecodeStream("ORG", "CONFIG", image)
		Expect(err).NotTo(HaveOccurred())
		Expect(entity).To(Equal(items.EntityOrgConfig))
		Expect(v).To(Equal(config.OrgConfig{SpendingMicros: new(int64(2_500_000)), Version: 3}))
		delete(image, "spending_limit")
		_, v, err = items.DecodeStream("ORG", "CONFIG", image)
		Expect(err).NotTo(HaveOccurred())
		Expect(v).To(Equal(config.OrgConfig{Version: 3}), "no spending limit is none")
	})

	It("decodes any other item, such as a step, to no entity", func() {
		entity, v, err := items.DecodeStream("BUILD#b1", "STEP#s1",
			map[string]events.DynamoDBAttributeValue{"pk": events.NewStringAttribute("BUILD#b1")})
		Expect(err).NotTo(HaveOccurred())
		Expect(entity).To(BeEmpty())
		Expect(v).To(BeNil())
	})
})

var _ = Describe("the reactor stream's filter", Label(testsupport.Unit, testsupport.Req(20), testsupport.Op("job.finish")), func() {
	It("passes the sort key of every entity DecodeStream decodes, and only those", func() {
		Expect(defs.ReactorStream.FilterSortKeys).To(ConsistOf(
			items.EntityBuild, items.EntityJob, items.EntityEnvironment, items.EntityAgent, items.EntityPipeline, items.EntityQueue,
			items.EntityUpload, items.OrgConfigKey.SK,
		))
	})

	It("refuses a chunk of a job's log", func() {
		Expect(defs.ReactorStream.FilterSortKeys).NotTo(ContainElement(items.LogChunkKey("j", 1).SK))
	})
})
