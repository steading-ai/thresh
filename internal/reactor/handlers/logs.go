package handlers

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/aws/aws-lambda-go/events"
	"github.com/steading-ai/workshop/log"

	"github.com/steading-ai/thresh/internal/domain/logs"
	"github.com/steading-ai/thresh/internal/domain/provision"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/reactor"
)

// Compactions asks for a job's log to be compacted once every chunk the
// edge accepted for it is stored.
type Compactions interface {
	Enqueue(ctx context.Context, jobID string) error
}

// Logs registers the log use cases: a job entering a terminal state has
// its log compacted, after the delay Compactions adds
// (docs/adr/0008-log-storage.md "Compaction"). A repeated enqueue is
// harmless, since compacting a compacted log changes nothing.
func Logs(reg *reactor.Registry, q Compactions) {
	reg.Register(reactor.EntityJob, func(c reactor.Change) bool {
		old, hadOld, cur, ok := jobs(c)
		return ok && state.Job.Terminal(cur.State) && (!hadOld || !state.Job.Terminal(old.State))
	}, func(ctx context.Context, c reactor.Change) error {
		return q.Enqueue(ctx, c.New.(provision.Job).ID)
	})
}

// Compact is the compaction queue's consumer: it compacts each message's
// job's log, and reports a message that fails in BatchItemFailures so
// only it is delivered again.
func Compact(svc *logs.Service, lg *log.Logger) func(context.Context, events.SQSEvent) (events.SQSEventResponse, error) {
	return func(ctx context.Context, ev events.SQSEvent) (events.SQSEventResponse, error) {
		var resp events.SQSEventResponse
		for _, m := range ev.Records {
			var c logs.Compaction
			err := json.Unmarshal([]byte(m.Body), &c)
			if err == nil && c.JobID == "" {
				err = fmt.Errorf("no job_id")
			}
			if err == nil {
				err = svc.Compact(ctx, c.JobID)
			}
			if err != nil {
				lg.Error(ctx, "log compaction failed", "message", m.MessageId, "job_id", c.JobID, "error", err.Error())
				resp.BatchItemFailures = append(resp.BatchItemFailures, events.SQSBatchItemFailure{ItemIdentifier: m.MessageId})
			}
		}
		return resp, nil
	}
}
