package items_test

import (
	"github.com/aws/aws-lambda-go/events"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/reactor"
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
	It("decodes a job's stream image into the job written", func() {
		j := items.Job{
			ID: "j1", BuildID: "b1", StepID: "s1", Attempt: 1, State: "finished", Version: 6,
			PipelineID: "p1", Priority: 3, EnvID: "e1",
			Finish: &items.JobFinish{ExitStatus: "2", FinishedAt: "2026-12-03T00:00:00.000Z"},
		}
		it, err := items.Encode(j)
		Expect(err).NotTo(HaveOccurred())

		entity, v, err := items.StreamCodec{}.Decode(reactor.Key{PK: "JOB#j1", SK: "JOB"}, streamImage(it))
		Expect(err).NotTo(HaveOccurred())
		Expect(entity).To(Equal(reactor.EntityJob))
		Expect(v).To(Equal(j))
	})

	DescribeTable("decodes each entity's own item into its type",
		func(v items.Keyed, entity reactor.Entity) {
			it, err := items.Encode(v)
			Expect(err).NotTo(HaveOccurred())
			k := v.Key()
			got, decoded, err := items.StreamCodec{}.Decode(reactor.Key{PK: k.PK, SK: k.SK}, streamImage(it))
			Expect(err).NotTo(HaveOccurred())
			Expect(got).To(Equal(entity))
			Expect(decoded).To(Equal(v))
		},
		Entry("a build", items.Build{ID: "b1", PipelineID: "p1", Number: 4, State: "running", Version: 2}, reactor.EntityBuild),
		Entry("an environment", items.Environment{ID: "e1", JobID: "j1", State: "bound", Version: 3}, reactor.EntityEnvironment),
		Entry("an agent", items.Agent{ID: "a1", EnvID: "e1", Version: 1}, reactor.EntityAgent),
		Entry("a pipeline", items.Pipeline{ID: "p1", Slug: "web", Version: 1}, reactor.EntityPipeline),
	)

	It("decodes any other item, such as a step, to no entity", func() {
		entity, v, err := items.StreamCodec{}.Decode(reactor.Key{PK: "BUILD#b1", SK: "STEP#s1"},
			map[string]events.DynamoDBAttributeValue{"pk": events.NewStringAttribute("BUILD#b1")})
		Expect(err).NotTo(HaveOccurred())
		Expect(entity).To(BeEmpty())
		Expect(v).To(BeNil())
	})
})
