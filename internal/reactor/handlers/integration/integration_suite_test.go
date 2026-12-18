package integration_test

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
)

func TestIntegration(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Handlers Integration Suite")
}

// createQueue writes queue id, the default of a cluster of the same name,
// whose template environments are provisioned from, with the key guard
// through which its cluster lists it, as targeting reads it.
func createQueue(ctx context.Context, table *store.Table, id string) {
	GinkgoHelper()
	it, err := items.Encode(items.Queue{
		ID: id, ClusterID: id, QueueKey: id, Default: true, Image: "image-" + id,
		MilliCPU: 1000, MemoryMiB: 1024, DiskMiB: 1024, Arch: "arm64", Version: state.First,
	})
	Expect(err).NotTo(HaveOccurred())
	g, err := items.Encode(queueGuard{key: items.QueueKeyKey(id, id), ID: id})
	Expect(err).NotTo(HaveOccurred())
	var tx store.Tx
	tx.Put(it, expression.ConditionBuilder{})
	tx.Put(g, expression.ConditionBuilder{})
	Expect(table.Write(ctx, &tx)).To(Succeed())
}

// queueGuard is a queue's key guard, naming the queue.
type queueGuard struct {
	key store.Key
	ID  string `dynamodbav:"id"`
}

func (g queueGuard) Key() store.Key { return g.key }
