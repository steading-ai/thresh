package items

import (
	"context"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/cancel"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/domain/status"
	"github.com/steading-ai/thresh/internal/store"
)

var (
	_ cancel.Branches   = Builds{}
	_ status.Successors = Builds{}
)

// Unfinished implements cancel.Branches through the by_parent index, which
// lists a pipeline's builds by number: it reads at most scan builds,
// newest first, from just below b, and keeps those of b's branch that
// haven't ended. The index is eventually consistent, so a build written
// moments before b may be missing, and a state may be just behind.
func (b Builds) Unfinished(ctx context.Context, of build.View, scan int) ([]cancel.Earlier, error) {
	parent, start := pipelineBuildsFrom(of)
	var out []cancel.Earlier
	for read := 0; read < scan && start != nil; {
		page, next, err := b.Table.IndexPage(ctx, byParent, parentPK, parent, int32(min(100, scan-read)), true, start)
		if err != nil {
			return nil, err
		}
		read += len(page)
		for _, it := range page {
			e, err := Decode[Build](it)
			if err != nil {
				return nil, err
			}
			if e.Branch != of.Branch || state.Build.Terminal(e.State) || e.State == state.BuildCanceling {
				continue
			}
			out = append(out, cancel.Earlier{ID: e.ID, Number: e.Number, State: e.State, BlockedState: e.BlockedState})
		}
		start = next
	}
	return out, nil
}

// pipelineBuildsFrom is the by_parent partition of of's pipeline and the
// start key just past of, in either direction.
func pipelineBuildsFrom(of build.View) (string, store.Item) {
	parent := "PIPELINE#" + of.PipelineID
	return parent, store.Item{
		"pk": &types.AttributeValueMemberS{Value: BuildKey(of.ID).PK}, "sk": &types.AttributeValueMemberS{Value: BuildKey(of.ID).SK},
		parentPK: &types.AttributeValueMemberS{Value: parent}, parentSK: &types.AttributeValueMemberS{Value: "BUILD#" + N10(of.Number)},
	}
}

// NewerOfCommit implements status.Successors through the by_parent index:
// it reads at most scan of the pipeline's builds above of, oldest first,
// for a webhook build of of's commit. The index is eventually consistent,
// so a newer build written moments ago may be missing.
func (b Builds) NewerOfCommit(ctx context.Context, of build.View, scan int) (bool, error) {
	parent, start := pipelineBuildsFrom(of)
	for read := 0; read < scan && start != nil; {
		page, next, err := b.Table.IndexPage(ctx, byParent, parentPK, parent, int32(min(100, scan-read)), false, start)
		if err != nil {
			return false, err
		}
		read += len(page)
		for _, it := range page {
			e, err := Decode[Build](it)
			if err != nil {
				return false, err
			}
			if e.Number > of.Number && e.Commit == of.Commit && e.Source == build.SourceWebhook {
				return true, nil
			}
		}
		start = next
	}
	return false, nil
}
