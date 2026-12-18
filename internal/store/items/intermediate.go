package items

import (
	"context"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/cancel"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/store"
)

var _ cancel.Branches = Builds{}

// Unfinished implements cancel.Branches through the by_parent index, which
// lists a pipeline's builds by number: it reads at most scan builds,
// newest first, from just below b, and keeps those of b's branch that
// haven't ended. The index is eventually consistent, so a build written
// moments before b may be missing, and a state may be just behind.
func (b Builds) Unfinished(ctx context.Context, of build.View, scan int) ([]cancel.Earlier, error) {
	parent := "PIPELINE#" + of.PipelineID
	start := store.Item{
		"pk": &types.AttributeValueMemberS{Value: BuildKey(of.ID).PK}, "sk": &types.AttributeValueMemberS{Value: BuildKey(of.ID).SK},
		parentPK: &types.AttributeValueMemberS{Value: parent}, parentSK: &types.AttributeValueMemberS{Value: "BUILD#" + N10(of.Number)},
	}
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
