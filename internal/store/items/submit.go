package items

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	"github.com/steading-ai/workshop/idempotency"

	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/domain/targeting"
	"github.com/steading-ai/thresh/internal/pipeline"
	"github.com/steading-ai/thresh/internal/store"
)

// Submissions creates submitted builds on the table: build.SubmitStore.
type Submissions struct {
	Table *store.Table
	// Blobs keeps the graphs past GraphInline.
	Blobs Blobs
}

var _ build.SubmitStore = Submissions{}

// PipelineSlugged implements build.SubmitStore.
func (s Submissions) PipelineSlugged(ctx context.Context, slug string) (config.Pipeline, error) {
	return Config{Table: s.Table}.PipelineSlugged(ctx, slug)
}

// Cluster implements build.SubmitStore.
func (s Submissions) Cluster(ctx context.Context, id string) (targeting.Cluster, error) {
	return Targeting{Table: s.Table}.Cluster(ctx, id)
}

// submitAttempts bounds how often Create takes its pipeline's next build
// number again after another build took it first.
const submitAttempts = 10

// Create implements build.SubmitStore. It writes the build, its graph, its
// steps, its jobs and the unplaced marker of each job no queue matched,
// and takes its pipeline's next build number, in one transaction.
func (s Submissions) Create(ctx context.Context, b build.NewBuild, receipt func(number uint64) (idempotency.Write, error)) (uint64, error) {
	return s.create(ctx, b, receipt, nil)
}

// create is Create, with also's actions added to the transaction after
// the build's, when also isn't nil.
func (s Submissions) create(ctx context.Context, b build.NewBuild, receipt func(number uint64) (idempotency.Write, error), also func(*store.Tx)) (uint64, error) {
	items, graphKey, err := newBuildItems(ctx, s.Blobs, b)
	if err != nil {
		return 0, err
	}
	n, err := s.write(ctx, b, items, receipt, also)
	if err != nil {
		retireLost(ctx, s.Table, s.Blobs, b.ID, b.State.Version, graphKey)
	}
	return n, err
}

// write takes b's pipeline's next build number and writes items for it,
// with receipt's write and also's actions, in one transaction.
func (s Submissions) write(ctx context.Context, b build.NewBuild, items func(n uint64) ([]store.Item, error), receipt func(number uint64) (idempotency.Write, error), also func(*store.Tx)) (uint64, error) {
	for range submitAttempts {
		p, err := get[Pipeline](ctx, s.Table, PipelineKey(b.PipelineID))
		if err != nil {
			return 0, fmt.Errorf("pipeline %s: %w", b.PipelineID, err)
		}
		n := p.NextBuildNumber
		var tx store.Tx
		tx.Update(PipelineKey(b.PipelineID),
			expression.Set(expression.Name("next_build_number"), expression.Value(n+1)).
				Set(expression.Name("last_build_at"), expression.Value(Time(b.CreatedAt))),
			expression.Name("next_build_number").Equal(expression.Value(n)))
		its, err := items(n)
		if err != nil {
			return 0, err
		}
		// Its first item is the build's.
		s.Table.CreateDeadlines(its[0], state.EntityBuild, state.Build.CreateTimers())
		for _, it := range its {
			tx.Put(it, expression.AttributeNotExists(expression.Name("pk")))
		}
		if receipt != nil {
			w, err := receipt(n)
			if err != nil {
				return 0, err
			}
			tx.Receipt(w)
		}
		if also != nil {
			also(&tx)
		}
		// A build that isn't created ended counts as activity until it
		// ends (docs/adr/0003-events-and-deadlines.md, "Reconciler").
		if !state.Build.Terminal(b.State.State) {
			countActivity(&tx, b.ID, 1)
		}
		err = writeRetrying(ctx, s.Table, &tx, conflictRetries, backoff)
		var txErr *store.TxError
		if errors.As(err, &txErr) && txErr.Index == 0 {
			continue
		}
		if err != nil {
			return 0, err
		}
		return n, nil
	}
	return 0, fmt.Errorf("pipeline %s: another build took its next number %d times", b.PipelineID, submitAttempts)
}

// newBuildItems encodes b, returning the items for build number n. A
// graph its item can't hold beside its node records goes in blobs first,
// and its key is returned.
func newBuildItems(ctx context.Context, blobs Blobs, b build.NewBuild) (func(n uint64) ([]store.Item, error), string, error) {
	graph, err := json.Marshal(b.Graph)
	if err != nil {
		return nil, "", err
	}
	if len(b.Jobs) > len(b.Graph.Nodes) {
		return nil, "", fmt.Errorf("build %s: %d jobs for a graph of %d nodes", b.ID, len(b.Jobs), len(b.Graph.Nodes))
	}
	gi := BuildGraph{BuildID: b.ID, Version: b.State.Version, Nodes: make([]GraphNode, len(b.Graph.Nodes))}
	fixed, err := jobItems(b.ID, b.PipelineID, b.CreatedAt, b.CreatedAt, b.Steps, b.Jobs, gi.Nodes)
	if err != nil {
		return nil, "", err
	}
	records, err := json.Marshal(gi.Nodes)
	if err != nil {
		return nil, "", err
	}
	if err := gi.setGraph(ctx, blobs, graph, len(records)); err != nil {
		return nil, "", err
	}
	git, err := Encode(gi)
	if err != nil {
		return nil, "", err
	}
	fixed = append(fixed, git)
	for _, k := range slices.Sorted(maps.Keys(b.MetaData)) {
		it, err := Encode(MetaData{BuildID: b.ID, Name: k, Value: b.MetaData[k]})
		if err != nil {
			return nil, "", err
		}
		fixed = append(fixed, it)
	}
	return func(n uint64) ([]store.Item, error) {
		bi := Build{
			ID: b.ID, PipelineID: b.PipelineID, Number: n, State: b.State.State, Version: b.State.Version,
			Commit: b.Commit, Branch: b.Branch, Message: b.Message, CreatedAt: Time(b.CreatedAt), Env: b.Env, Source: b.Source,
			OriginBranch: b.Origin.Branch, OriginPullRequest: &b.Origin.PullRequest,
		}
		if p := b.Parent; p != nil {
			bi.TriggeredFromBuild, bi.TriggeredFromJob, bi.TriggerDepth = p.BuildID, p.JobID, p.Depth
		}
		it, err := Encode(bi)
		return append([]store.Item{it}, fixed...), err
	}, gi.GraphKey, nil
}

// jobItems returns the items of steps and of jobs, each job scheduled at
// scheduledAt and created at created, and records each job, its soft_fail, and its step's retry
// attribute and concurrency group in nodes, the graph item's record of
// its nodes by ID.
func jobItems(buildID, pipelineID string, scheduledAt, created time.Time, steps []build.NewStep, jobs []build.NewJob, nodes []GraphNode) ([]store.Item, error) {
	var fixed []store.Item
	node := map[string]int{}
	for _, j := range jobs {
		node[j.StepID] = int(j.Node)
	}
	for _, st := range steps {
		def, err := json.Marshal(st.Step)
		if err != nil {
			return nil, err
		}
		item := Step{ID: st.ID, BuildID: buildID, Definition: string(def)}
		if n, ok := node[st.ID]; ok {
			item.Node = &n
		}
		it, err := Encode(item)
		if err != nil {
			return nil, err
		}
		fixed = append(fixed, it)
	}
	byID := map[string]build.NewStep{}
	for _, st := range steps {
		byID[st.ID] = st
	}
	for _, j := range jobs {
		if int(j.Node) < 0 || int(j.Node) >= len(nodes) {
			return nil, fmt.Errorf("build %s: job %s names node %d of a graph of %d", buildID, j.ID, j.Node, len(nodes))
		}
		gj := GraphJob{ID: j.ID}
		if sf := byID[j.StepID].Step.SoftFail; sf != nil {
			raw, err := json.Marshal(sf)
			if err != nil {
				return nil, err
			}
			gj.SoftFail = string(raw)
		}
		nodes[j.Node].Jobs = append(nodes[j.Node].Jobs, gj)
		if r := byID[j.StepID].Step.Retry; r != nil && nodes[j.Node].Retry == "" {
			raw, err := json.Marshal(r)
			if err != nil {
				return nil, err
			}
			nodes[j.Node].Retry = string(raw)
		}
		job := Job{
			ID: j.ID, BuildID: buildID, StepID: j.StepID, Attempt: 1, State: j.State.State, Version: j.State.Version,
			PipelineID: pipelineID, Priority: int32(j.Priority), ScheduledAt: Time(scheduledAt), CreatedAt: Time(created), UploadOrder: j.UploadOrder,
		}
		if st := byID[j.StepID].Step; Grouped(st) {
			job.SetGroup(st)
			nodes[j.Node].ConcurrencyGroup = job.ConcurrencyGroup
		}
		placed := PlacedJob(job, j.ClusterID, j.Placement)
		if byID[j.StepID].Step.Kind == pipeline.KindTrigger {
			// A trigger step's job runs on no queue, so it waits for none.
			job.ClusterID, job.Trigger = j.ClusterID, true
			placed = []Keyed{job}
		}
		for _, v := range placed {
			it, err := Encode(v)
			if err != nil {
				return nil, err
			}
			fixed = append(fixed, it)
		}
	}
	return fixed, nil
}

// Origin returns the build.Origin of b's chain. A build with none recorded
// has an unknown origin, which Origin gives as a pull request on no branch,
// so nothing that needs a known branch or no pull request is granted it.
func (b Build) Origin() build.Origin {
	if b.OriginPullRequest == nil {
		return build.Origin{PullRequest: true}
	}
	return build.Origin{Branch: b.OriginBranch, PullRequest: *b.OriginPullRequest}
}
