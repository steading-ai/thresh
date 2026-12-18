package operator

import (
	"maps"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	threshv1 "github.com/steading-ai/thresh/gen/thresh/v1"
	"github.com/steading-ai/thresh/internal/domain/agent"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/ids"
	"github.com/steading-ai/thresh/internal/domain/state"
)

// created is when the entity whose ID is id was created: its ULID's time,
// or nil for an ID that isn't one.
func created(id string) *timestamppb.Timestamp {
	if t, ok := ids.Time(id); ok {
		return timestamppb.New(t)
	}
	return nil
}

// Cluster is c.
func Cluster(c config.Cluster) *threshv1.Cluster {
	return &threshv1.Cluster{ClusterId: c.ID, Name: c.Name, Description: c.Description, CreatedAt: created(c.ID)}
}

// clusterOf is base with the fields m carries.
func clusterOf(m *threshv1.Cluster, base config.Cluster) config.Cluster {
	base.Name, base.Description = m.GetName(), m.GetDescription()
	return base
}

// Queue is q. Its limit and price are set and read through SetLimits,
// SetPrices and CapacityService.
func Queue(q config.Queue) *threshv1.Queue {
	t, r := q.Template, q.Template.Resources
	return &threshv1.Queue{
		QueueId: q.ID, ClusterId: q.ClusterID, Key: q.Key, Description: q.Description, ClusterDefault: q.Default,
		Template: &threshv1.EnvironmentTemplate{
			Backend: t.Backend, Image: t.Image, VcpuMillis: int32(r.MilliCPU), MemoryMib: int32(r.MemoryMiB),
			DiskMib: int32(r.DiskMiB), Arch: r.Arch, Tags: t.Tags, ExpectedMinutes: int32(t.ExpectedMinutes),
			WorkloadIdentity: t.WorkloadIdentity,
		},
		CreatedAt: created(q.ID),
	}
}

// queueOf is base with the fields m carries. base keeps its ID, version,
// limit and price.
func queueOf(m *threshv1.Queue, base config.Queue) config.Queue {
	base.ClusterID, base.Key, base.Description, base.Default = m.GetClusterId(), m.GetKey(), m.GetDescription(), m.GetClusterDefault()
	t := m.GetTemplate()
	base.Template.Backend, base.Template.Image = t.GetBackend(), t.GetImage()
	base.Template.Resources = config.Resources{
		MilliCPU: int(t.GetVcpuMillis()), MemoryMiB: int(t.GetMemoryMib()), DiskMiB: int(t.GetDiskMib()), Arch: t.GetArch(),
	}
	base.Template.Tags = nil
	if len(t.GetTags()) > 0 {
		base.Template.Tags = maps.Clone(t.GetTags())
	}
	base.Template.ExpectedMinutes = int(t.GetExpectedMinutes())
	base.Template.WorkloadIdentity = t.GetWorkloadIdentity()
	return base
}

// Pipeline is p. Its limit is set and read through SetLimits and
// CapacityService.
func Pipeline(p config.Pipeline) *threshv1.Pipeline {
	return &threshv1.Pipeline{
		Slug: p.Slug, Name: p.Name, ClusterId: p.ClusterID, Repository: p.Repository, DefaultBranch: p.DefaultBranch,
		Steps: p.Steps, CreatedAt: created(p.ID), Priority: int32(p.Priority),
		DefaultTimeoutMinutes: int32(p.DefaultTimeout), MaximumTimeoutMinutes: int32(p.MaximumTimeout),
		OidcAudiences:          p.OIDCAudiences,
		SkipQueuedBranchBuilds: p.SkipQueuedBranchBuilds, SkipQueuedBranchBuildsFilter: p.SkipQueuedBranchBuildsFilter,
		CancelRunningBranchBuilds: p.CancelRunningBranchBuilds, CancelRunningBranchBuildsFilter: p.CancelRunningBranchBuildsFilter,
	}
}

// pipelineOf is base with the fields m carries. base keeps its ID,
// version and limit.
func pipelineOf(m *threshv1.Pipeline, base config.Pipeline) config.Pipeline {
	base.Slug, base.Name, base.ClusterID, base.Repository = m.GetSlug(), m.GetName(), m.GetClusterId(), m.GetRepository()
	base.DefaultBranch, base.Steps, base.Priority = m.GetDefaultBranch(), m.GetSteps(), int(m.GetPriority())
	base.DefaultTimeout, base.MaximumTimeout = int(m.GetDefaultTimeoutMinutes()), int(m.GetMaximumTimeoutMinutes())
	base.OIDCAudiences = nil
	if len(m.GetOidcAudiences()) > 0 {
		base.OIDCAudiences = append([]string(nil), m.GetOidcAudiences()...)
	}
	base.SkipQueuedBranchBuilds, base.SkipQueuedBranchBuildsFilter = m.GetSkipQueuedBranchBuilds(), m.GetSkipQueuedBranchBuildsFilter()
	base.CancelRunningBranchBuilds, base.CancelRunningBranchBuildsFilter = m.GetCancelRunningBranchBuilds(), m.GetCancelRunningBranchBuildsFilter()
	return base
}

// limit is a scope's limit, with no max_environments for none.
func limit(scope threshv1.LimitScope, queueID, slug string, l int) *threshv1.Limit {
	out := &threshv1.Limit{Scope: scope, QueueId: queueID, PipelineSlug: slug}
	if l > 0 {
		n := int32(l)
		out.MaxEnvironments = &n
	}
	return out
}

// envStates maps an environment's state to the API's.
var envStates = map[state.EnvState]threshv1.EnvironmentState{
	state.EnvRequested:    threshv1.EnvironmentState_ENVIRONMENT_STATE_REQUESTED,
	state.EnvProvisioning: threshv1.EnvironmentState_ENVIRONMENT_STATE_PROVISIONING,
	state.EnvBooting:      threshv1.EnvironmentState_ENVIRONMENT_STATE_BOOTING,
	state.EnvBound:        threshv1.EnvironmentState_ENVIRONMENT_STATE_BOUND,
	state.EnvDraining:     threshv1.EnvironmentState_ENVIRONMENT_STATE_DRAINING,
	state.EnvTerminated:   threshv1.EnvironmentState_ENVIRONMENT_STATE_TERMINATED,
	state.EnvFailed:       threshv1.EnvironmentState_ENVIRONMENT_STATE_FAILED,
}

// Environment is e, as the API answers it.
func Environment(e agent.Env) *threshv1.Environment {
	return &threshv1.Environment{
		EnvironmentId: e.ID, JobId: e.JobID, QueueId: e.QueueID, State: envStates[e.State], AgentId: e.AgentID,
		CreatedAt: stamp(e.CreatedAt), HeartbeatAt: stamp(e.HeartbeatAt), EndedAt: stamp(e.EndedAt),
	}
}

// stamp is t, or nil when it is zero.
func stamp(t time.Time) *timestamppb.Timestamp {
	if t.IsZero() {
		return nil
	}
	return timestamppb.New(t)
}
