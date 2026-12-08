package store_test

import (
	"errors"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/meter"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("A metered table", Label(testsupport.Unit, testsupport.Req(36)), func() {
	BeforeEach(testsupport.ForbidNetwork)

	It("asks for the capacity each call consumes and counts it against the context's meter", func(ctx SpecContext) {
		api := &fakeAPI{
			get: func(in *dynamodb.GetItemInput) (*dynamodb.GetItemOutput, error) {
				Expect(in.ReturnConsumedCapacity).To(Equal(types.ReturnConsumedCapacityTotal))
				return &dynamodb.GetItemOutput{Item: versionItem(1), ConsumedCapacity: &types.ConsumedCapacity{CapacityUnits: aws.Float64(0.5)}}, nil
			},
			batchGet: func(in *dynamodb.BatchGetItemInput) (*dynamodb.BatchGetItemOutput, error) {
				Expect(in.ReturnConsumedCapacity).To(Equal(types.ReturnConsumedCapacityTotal))
				return &dynamodb.BatchGetItemOutput{ConsumedCapacity: []types.ConsumedCapacity{{CapacityUnits: aws.Float64(1)}, {CapacityUnits: aws.Float64(2)}}}, nil
			},
		}
		t := store.New(api, "t")
		mctx, m := meter.Start(ctx)
		_, err := t.Get(mctx, jobKey(1), true)
		Expect(err).NotTo(HaveOccurred())
		_, err = t.GetMany(mctx, []store.Key{jobKey(2)}, false)
		Expect(err).NotTo(HaveOccurred())
		Expect(m.CapacityUnits()).To(Equal(3.5))
		Expect(m.ReadUnits()).To(Equal(3.5), "a get and a batch get read")
		Expect(m.Calls()).To(Equal(2))
	})

	It("counts a transaction's capacity over every table it wrote, and an update's", func(ctx SpecContext) {
		api := &fakeAPI{
			transact: func(in *dynamodb.TransactWriteItemsInput) (*dynamodb.TransactWriteItemsOutput, error) {
				Expect(in.ReturnConsumedCapacity).To(Equal(types.ReturnConsumedCapacityTotal))
				return &dynamodb.TransactWriteItemsOutput{ConsumedCapacity: []types.ConsumedCapacity{{CapacityUnits: aws.Float64(4)}, {CapacityUnits: aws.Float64(2)}}}, nil
			},
			update: func(in *dynamodb.UpdateItemInput) (*dynamodb.UpdateItemOutput, error) {
				Expect(in.ReturnConsumedCapacity).To(Equal(types.ReturnConsumedCapacityTotal))
				return &dynamodb.UpdateItemOutput{Attributes: versionItem(2), ConsumedCapacity: &types.ConsumedCapacity{CapacityUnits: aws.Float64(1)}}, nil
			},
		}
		t := store.New(api, "t")
		mctx, m := meter.Start(ctx)
		Expect(t.Write(mctx, new(store.Tx).Update(jobKey(1), setState("running"), expression.ConditionBuilder{}))).To(Succeed())
		_, err := t.Update(mctx, jobKey(1), setState("finished"), expression.ConditionBuilder{})
		Expect(err).NotTo(HaveOccurred())
		Expect(m.CapacityUnits()).To(Equal(7.0))
		Expect(m.WriteUnits()).To(Equal(7.0), "a transaction and an update write")
		Expect(m.Calls()).To(Equal(2))
	})

	It("counts nothing for a call that failed", func(ctx SpecContext) {
		api := &fakeAPI{get: func(*dynamodb.GetItemInput) (*dynamodb.GetItemOutput, error) { return nil, errors.New("throttled") }}
		mctx, m := meter.Start(ctx)
		_, err := store.New(api, "t").Get(mctx, jobKey(1), true)
		Expect(err).To(HaveOccurred())
		Expect(m.Calls()).To(BeZero())
	})
})
