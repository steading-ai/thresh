package items

import (
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"

	"github.com/steading-ai/thresh/internal/store"
)

// Share is a pipeline's fair share of a queue: `SHARE#<queueID>` /
// `PIPELINE#<pipelineID>` (docs/data-model.md, "fair share";
// docs/adr/0005-capacity-and-scheduling.md, "Fairness").
type Share struct {
	QueueID    string `dynamodbav:"-"`
	PipelineID string `dynamodbav:"-"`
	// Envs counts its environments in the queue that haven't ended, and
	// Runnable its runnable jobs in the queue.
	Envs     int `dynamodbav:"envs"`
	Runnable int `dynamodbav:"runnable"`
	// Since is the round from which it has waited, and Eligible whether
	// the last pass found it eligible.
	Since    uint64 `dynamodbav:"since,omitempty"`
	Eligible bool   `dynamodbav:"eligible,omitempty"`
}

// Key implements Keyed.
func (s Share) Key() store.Key { return ShareKey(s.QueueID, s.PipelineID) }

// SharePartition is the partition of queue's share items.
func SharePartition(queue string) string { return "SHARE#" + queue }

// sharePrefix starts the sort key of every share item.
const sharePrefix = "PIPELINE#"

// ShareKey is the key of pipeline's share item in queue.
func ShareKey(queue, pipeline string) store.Key {
	return store.Key{PK: SharePartition(queue), SK: sharePrefix + pipeline}
}

// shareRunnable is the update that adds n to a share item's runnable
// jobs, creating the item when it doesn't exist.
func shareRunnable(n int) expression.UpdateBuilder {
	return expression.Add(expression.Name("runnable"), expression.Value(n))
}

// shareKeyed groups counts by share item, so a transaction touches each
// item once however many of its jobs it moves.
type shareKeyed struct {
	order []store.Key
	n     map[store.Key]int
}

func (s *shareKeyed) add(k store.Key, n int) {
	if s.n == nil {
		s.n = map[store.Key]int{}
	}
	if _, ok := s.n[k]; !ok {
		s.order = append(s.order, k)
	}
	s.n[k] += n
}

func (s *shareKeyed) has(k store.Key) bool {
	_, ok := s.n[k]
	return ok
}

// updates adds to tx one runnable update for each share item whose count
// changed.
func (s *shareKeyed) updates(tx *store.Tx) {
	for _, k := range s.order {
		if n := s.n[k]; n != 0 {
			tx.Update(k, shareRunnable(n), expression.ConditionBuilder{})
		}
	}
}
