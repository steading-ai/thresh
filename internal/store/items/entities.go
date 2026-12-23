package items

import (
	"fmt"
	"hash/fnv"

	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/store"
)

// Build is a build of a pipeline: `BUILD#<buildID>` / `BUILD`.
type Build struct {
	ID         string           `dynamodbav:"id"`
	PipelineID string           `dynamodbav:"pipeline_id"`
	Number     uint64           `dynamodbav:"number"`
	State      state.BuildState `dynamodbav:"state"`
	Version    state.Version    `dynamodbav:"version"`
	// BlockedState is a blocked build's blocked_state: failed, running or
	// passed (step_types/block_step.md).
	BlockedState string `dynamodbav:"blocked_state,omitempty"`
	Commit       string `dynamodbav:"commit,omitempty"`
	Branch       string `dynamodbav:"branch,omitempty"`
	Message      string `dynamodbav:"message,omitempty"`
	CreatedAt    string `dynamodbav:"created_at,omitempty"`
	// StartedAt and FinishedAt are when it started and when it last
	// ended, as recordTimes keeps them.
	StartedAt  string `dynamodbav:"started_at,omitempty"`
	FinishedAt string `dynamodbav:"finished_at,omitempty"`
	// Env is the environment it was submitted with, which its steps
	// already carry.
	Env map[string]string `dynamodbav:"env,omitempty"`
	// Source is how the build was created: build.SourceTrigger for a
	// trigger step's child build, build.SourceWebhook for a GitHub
	// delivery's, empty for the native API's.
	Source string `dynamodbav:"source,omitempty"`
	// TriggeredFromBuild and TriggeredFromJob are the build and the trigger
	// step's job that created it, and TriggerDepth how deep it is in its
	// chain of triggered builds; absent for one nothing triggered.
	TriggeredFromBuild string `dynamodbav:"triggered_from_build_id,omitempty"`
	TriggeredFromJob   string `dynamodbav:"triggered_from_job_id,omitempty"`
	TriggerDepth       int    `dynamodbav:"trigger_depth,omitempty"`
	// OriginBranch and OriginPullRequest are the build.Origin of its chain
	// of triggered builds. A build written before Thresh recorded origins
	// has no OriginPullRequest.
	OriginBranch      string `dynamodbav:"origin_branch,omitempty"`
	OriginPullRequest *bool  `dynamodbav:"origin_pull_request,omitempty"`
	Canceled
}

// Canceled is who canceled a build or job and why, as the first
// cancellation that reached it recorded them.
type Canceled struct {
	CancelReason string `dynamodbav:"cancel_reason,omitempty"`
	CanceledBy   string `dynamodbav:"canceled_by,omitempty"`
}

// MetaData is one build meta-data entry: `BUILD#<buildID>` /
// `META#<key>`.
type MetaData struct {
	BuildID string `dynamodbav:"build_id"`
	Name    string `dynamodbav:"key"`
	Value   string `dynamodbav:"value"`
}

// MetaDataKey is the item key of buildID's meta-data entry name.
func MetaDataKey(buildID, name string) store.Key {
	return store.Key{PK: "BUILD#" + buildID, SK: "META#" + name}
}

// Key implements Keyed.
func (m MetaData) Key() store.Key { return MetaDataKey(m.BuildID, m.Name) }

// Pipeline is a pipeline: `PIPELINE#<pipelineID>` / `PIPELINE`, listed
// under `ORG#PIPELINES` by slug.
type Pipeline struct {
	ID   string `dynamodbav:"id"`
	Slug string `dynamodbav:"slug"`
	// Name is its display name, and Steps its steps' YAML.
	Name          string `dynamodbav:"name,omitempty"`
	Steps         string `dynamodbav:"steps,omitempty"`
	Repository    string `dynamodbav:"repository"`
	Provider      string `dynamodbav:"provider,omitempty"`
	DefaultBranch string `dynamodbav:"default_branch,omitempty"`
	ClusterID     string `dynamodbav:"cluster_id,omitempty"`
	// Priority is the priority its jobs take when their step sets none.
	Priority int           `dynamodbav:"priority,omitempty"`
	Version  state.Version `dynamodbav:"version"`
	// NextBuildNumber is the number the pipeline's next build takes.
	NextBuildNumber uint64 `dynamodbav:"next_build_number"`
	// LastBuildAt is when its latest build was submitted, written with
	// the number the build took.
	LastBuildAt string `dynamodbav:"last_build_at,omitempty"`
	// Limit copies the limit its capacity counter holds, written in the
	// same transaction; the counter's is the one a reservation checks.
	Limit int `dynamodbav:"limit,omitempty"`
	// DefaultTimeout and MaximumTimeout are its command steps' default
	// and maximum timeouts, in minutes.
	DefaultTimeout int `dynamodbav:"default_timeout_minutes,omitempty"`
	MaximumTimeout int `dynamodbav:"maximum_timeout_minutes,omitempty"`
	// OIDCAudiences are the audiences its jobs' OIDC tokens may name
	// besides the default.
	OIDCAudiences []string `dynamodbav:"oidc_audiences,omitempty"`
	// The intermediate-build settings and their branch filters
	// (cancel.Intermediate).
	SkipQueuedBranchBuilds          bool   `dynamodbav:"skip_queued_branch_builds,omitempty"`
	SkipQueuedBranchBuildsFilter    string `dynamodbav:"skip_queued_branch_builds_filter,omitempty"`
	CancelRunningBranchBuilds       bool   `dynamodbav:"cancel_running_branch_builds,omitempty"`
	CancelRunningBranchBuildsFilter string `dynamodbav:"cancel_running_branch_builds_filter,omitempty"`
}

// PipelineKey is the key of the pipeline id.
func PipelineKey(id string) store.Key { return store.Key{PK: "PIPELINE#" + id, SK: "PIPELINE"} }

// Key implements Keyed.
func (p Pipeline) Key() store.Key { return PipelineKey(p.ID) }

// Step is a build's step: `BUILD#<buildID>` / `STEP#<stepID>`.
type Step struct {
	ID      string `dynamodbav:"id"`
	BuildID string `dynamodbav:"build_id"`
	// Definition is the step as internal/pipeline's Step encodes to JSON.
	Definition string `dynamodbav:"definition"`
	// Node is the ID of the graph node whose jobs include the step's, nil
	// for a step written before steps recorded it.
	Node *int `dynamodbav:"node,omitempty"`
}

// StepKey is the key of buildID's step stepID.
func StepKey(buildID, stepID string) store.Key {
	return store.Key{PK: "BUILD#" + buildID, SK: "STEP#" + stepID}
}

// Key implements Keyed.
func (s Step) Key() store.Key { return StepKey(s.BuildID, s.ID) }

// BuildKey is the key of the build id.
func BuildKey(id string) store.Key { return store.Key{PK: "BUILD#" + id, SK: "BUILD"} }

// Key implements Keyed.
func (b Build) Key() store.Key { return BuildKey(b.ID) }

// Parent lists the build under its pipeline, by number.
func (b Build) Parent() store.Key {
	return store.Key{PK: "PIPELINE#" + b.PipelineID, SK: "BUILD#" + N10(b.Number)}
}

// Job is one attempt of a step: `JOB#<jobID>` / `JOB`.
type Job struct {
	ID         string         `dynamodbav:"id"`
	BuildID    string         `dynamodbav:"build_id"`
	StepID     string         `dynamodbav:"step_id"`
	Attempt    uint64         `dynamodbav:"attempt"`
	State      state.JobState `dynamodbav:"state"`
	Version    state.Version  `dynamodbav:"version"`
	PipelineID string         `dynamodbav:"pipeline_id"`
	// ClusterID is its pipeline's cluster, and Agents the merged agents
	// rules that resolved, or failed to resolve, its queue.
	ClusterID string            `dynamodbav:"cluster_id,omitempty"`
	Agents    map[string]string `dynamodbav:"agents,omitempty"`
	QueueID   string            `dynamodbav:"queue_id,omitempty"`
	// WaitReason says why no queue matched its agents rules; a job with
	// one has an UnplacedJob item in its cluster's partition.
	WaitReason string `dynamodbav:"wait_reason,omitempty"`
	Priority   int32  `dynamodbav:"priority"`
	EnvID      string `dynamodbav:"env_id,omitempty"`
	// RetryOf is the job this attempt retries, and RetriedBy the attempt
	// that retries this one, once one does.
	RetryOf   string `dynamodbav:"retry_of,omitempty"`
	RetriedBy string `dynamodbav:"retried_by,omitempty"`
	// AutoRetries counts, for each of its step's automatic retry rules,
	// the retries that rule made of the step's job before this attempt.
	AutoRetries []int `dynamodbav:"auto_retries,omitempty"`
	// RetryReason and RetryActor are why and by whom this attempt was
	// made by hand.
	RetryReason string `dynamodbav:"retry_reason,omitempty"`
	RetryActor  string `dynamodbav:"retry_actor,omitempty"`
	// Trigger marks a trigger step's job, which runs on no queue, so it
	// and its retries are never placed. TriggeredBuild is the child build
	// it created, and TriggerError why it created none.
	Trigger        bool   `dynamodbav:"trigger,omitempty"`
	TriggeredBuild string `dynamodbav:"triggered_build_id,omitempty"`
	TriggerError   string `dynamodbav:"trigger_error,omitempty"`
	ScheduledAt    string `dynamodbav:"scheduled_at,omitempty"`
	// CreatedAt is when this attempt's item was written. A retry keeps
	// its job's ScheduledAt but has its own CreatedAt, which its expiry
	// counts from.
	CreatedAt string `dynamodbav:"created_at,omitempty"`
	// TimeoutMinutes is its effective timeout, and TimeoutCapMinutes the
	// lower of its pipeline's and the organization's maximums, set by the
	// accepted acquire; absent for none.
	TimeoutMinutes    int `dynamodbav:"timeout_minutes,omitempty"`
	TimeoutCapMinutes int `dynamodbav:"timeout_cap_minutes,omitempty"`
	// AcquiredAt, StartReceivedAt and FinishReceivedAt are the server's
	// receive times of the accepted acquire, start and finish.
	AcquiredAt       string `dynamodbav:"acquired_at,omitempty"`
	StartReceivedAt  string `dynamodbav:"start_received_at,omitempty"`
	FinishReceivedAt string `dynamodbav:"finish_received_at,omitempty"`
	// StartedAt is the started_at the agent reported.
	StartedAt string `dynamodbav:"started_at,omitempty"`
	// EndedAt is the server's time of the write that made the job
	// terminal.
	EndedAt string `dynamodbav:"ended_at,omitempty"`
	// Finish is the accepted finish, as the agent reported it, but for an
	// exit status a promised failure replaced (job.Service.Finish).
	Finish *JobFinish `dynamodbav:"finish,omitempty"`
	// Promise is the failure the job promised, nil for none.
	Promise *JobPromise `dynamodbav:"promise,omitempty"`
	// CapturedErrors counts the error reports the job stored.
	CapturedErrors int `dynamodbav:"captured_errors,omitempty"`
	Canceled
	// UnacquiredEnvs counts the environments that reached provisioning
	// for the job and ended before it was acquired (provision.GiveUpAfter).
	UnacquiredEnvs int `dynamodbav:"unacquired_envs,omitempty"`
	// UploadOrder is the job's position in its build's upload, which
	// breaks ties in dispatch order.
	UploadOrder uint64 `dynamodbav:"upload_order,omitempty"`
	// RunnablePK, RunnablePPK, RunnableSK and RunnableAt put a runnable
	// job in the runnable indexes (docs/data-model.md); SetRunnable sets
	// them.
	RunnablePK  string `dynamodbav:"runnable_pk,omitempty"`
	RunnablePPK string `dynamodbav:"runnable_ppk,omitempty"`
	RunnableSK  string `dynamodbav:"runnable_sk,omitempty"`
	RunnableAt  string `dynamodbav:"runnable_at,omitempty"`
	// ConcurrencyGroup, ConcurrencyLimit and ConcurrencyMethod are its
	// step's concurrency group as the job was created with it (R15); a
	// job of no group has none. LimitedPK and LimitedSK queue it in its
	// group until it takes a slot or ends (docs/data-model.md
	// "Concurrency slot"); SetQueued sets them.
	ConcurrencyGroup  string `dynamodbav:"concurrency_group,omitempty"`
	ConcurrencyLimit  int    `dynamodbav:"concurrency_limit,omitempty"`
	ConcurrencyMethod string `dynamodbav:"concurrency_method,omitempty"`
	LimitedPK         string `dynamodbav:"limited_pk,omitempty"`
	LimitedSK         string `dynamodbav:"limited_sk,omitempty"`
}

// JobPromise is a job's job.promise_failure request.
type JobPromise struct {
	ExitStatus int    `dynamodbav:"exit_status"`
	Reason     string `dynamodbav:"reason,omitempty"`
}

// CapturedError is one of a job's error reports:
// `JOB#<jobID>` / `ERROR#<idempotency key>`.
type CapturedError struct {
	JobID      string `dynamodbav:"job_id"`
	ReportKey  string `dynamodbav:"key"`
	Code       string `dynamodbav:"code"`
	Message    string `dynamodbav:"message"`
	Timestamp  string `dynamodbav:"timestamp,omitempty"`
	ReceivedAt string `dynamodbav:"received_at"`
}

// CapturedErrorKey is the key of job jobID's report key.
func CapturedErrorKey(jobID, key string) store.Key {
	return store.Key{PK: "JOB#" + jobID, SK: "ERROR#" + key}
}

// Key implements Keyed.
func (e CapturedError) Key() store.Key { return CapturedErrorKey(e.JobID, e.ReportKey) }

// JobFinish is a job's accepted job.finish request.
type JobFinish struct {
	ExitStatus        string `dynamodbav:"exit_status"`
	Signal            string `dynamodbav:"signal,omitempty"`
	SignalReason      string `dynamodbav:"signal_reason,omitempty"`
	FinishedAt        string `dynamodbav:"finished_at,omitempty"`
	ChunksFailedCount int    `dynamodbav:"chunks_failed_count"`
}

// JobKey is the key of the job id.
func JobKey(id string) store.Key { return store.Key{PK: "JOB#" + id, SK: "JOB"} }

// Key implements Keyed.
func (j Job) Key() store.Key { return JobKey(j.ID) }

// Parent lists the job under its build, by step and attempt.
func (j Job) Parent() store.Key {
	return store.Key{PK: "BUILD#" + j.BuildID, SK: "JOB#" + j.StepID + "#" + N10(j.Attempt)}
}

// Environment is the execution environment of one job attempt:
// `ENV#<envID>` / `ENV`.
type Environment struct {
	ID      string `dynamodbav:"id"`
	JobID   string `dynamodbav:"job_id"`
	QueueID string `dynamodbav:"queue_id,omitempty"`
	// PipelineID is its job's pipeline, whose fair share of the queue
	// counts it until it ends.
	PipelineID string         `dynamodbav:"pipeline_id,omitempty"`
	State      state.EnvState `dynamodbav:"state"`
	Version    state.Version  `dynamodbav:"version"`
	VCPU       int            `dynamodbav:"vcpu,omitempty"`
	Memory     int            `dynamodbav:"memory,omitempty"`
	// Ref is the backend's handle on it.
	Ref string `dynamodbav:"ref,omitempty"`
	// AgentID is the agent its first registration created.
	AgentID string `dynamodbav:"agent_id,omitempty"`
	// HeartbeatAt is its agent's last heartbeat.
	HeartbeatAt string `dynamodbav:"heartbeat_at,omitempty"`
	// EndedAt is the server's time of the release transaction that ended
	// it.
	EndedAt string `dynamodbav:"ended_at,omitempty"`
	// Holds are the scopes of the capacity counters its reservation
	// incremented, `GLOBAL`, `QUEUE#<queueID>` and `PIPELINE#<pipelineID>`,
	// which its end decrements.
	Holds []string `dynamodbav:"holds,omitempty"`
	// LivePK and ReconciledAt list a non-terminal environment in the
	// live_envs index, by when the reconciler last visited it; its end
	// removes LivePK.
	LivePK       string `dynamodbav:"live_pk,omitempty"`
	ReconciledAt string `dynamodbav:"reconciled_at,omitempty"`
	// SpendMonth, SpendEstimate, HourlyPrice and ReservedAt are the
	// spending its reservation counted in SpendMonth's ledger, which its
	// end replaces with its actual cost (docs/data-model.md, "Release
	// transaction"); absent on an environment reserved before spending
	// was kept.
	SpendMonth    string `dynamodbav:"spend_month,omitempty"`
	SpendEstimate int64  `dynamodbav:"spend_estimate,omitempty"`
	HourlyPrice   int64  `dynamodbav:"hourly_price_micros,omitempty"`
	ReservedAt    string `dynamodbav:"reserved_at,omitempty"`
	// LaunchRefusals counts the launches its backend refused for now
	// (docs/adr/0005-capacity-and-scheduling.md, check 4).
	LaunchRefusals int `dynamodbav:"launch_refusals,omitempty"`
	// AcquireWindowDue is its acquire window's due time, and
	// LaunchRetryEpoch and LaunchRetryDue its launch retry's deadline, as
	// the deadline writers keep them (docs/data-model.md, "timer epoch").
	AcquireWindowDue string `dynamodbav:"deadline.acquire_window.due,omitempty"`
	LaunchRetryEpoch int64  `dynamodbav:"deadline.launch_retry.epoch,omitempty"`
	LaunchRetryDue   string `dynamodbav:"deadline.launch_retry.due,omitempty"`
}

// LiveShards is how many partitions the live_envs index spreads
// environments over (docs/data-model.md, "Indexes").
const LiveShards = 16

// LivePK is the live_envs partition of environment id: `LIVE#<0-15>` by a
// hash of its ID.
func LivePK(id string) string {
	h := fnv.New32a()
	_, _ = h.Write([]byte(id))
	return fmt.Sprintf("LIVE#%d", h.Sum32()%LiveShards)
}

// EnvironmentKey is the key of the environment id.
func EnvironmentKey(id string) store.Key { return store.Key{PK: "ENV#" + id, SK: "ENV"} }

// Key implements Keyed.
func (e Environment) Key() store.Key { return EnvironmentKey(e.ID) }

// Parent lists the environment under its job.
func (e Environment) Parent() store.Key {
	return store.Key{PK: "JOB#" + e.JobID, SK: "ENV#" + e.ID}
}

// Agent is an agent registration, created by register:
// `AGENT#<agentID>` / `AGENT`.
type Agent struct {
	ID      string        `dynamodbav:"id"`
	EnvID   string        `dynamodbav:"env_id"`
	Name    string        `dynamodbav:"name,omitempty"`
	Version state.Version `dynamodbav:"version"`
	// What the agent registered with.
	Hostname     string   `dynamodbav:"hostname,omitempty"`
	OS           string   `dynamodbav:"os,omitempty"`
	Arch         string   `dynamodbav:"arch,omitempty"`
	AgentVersion string   `dynamodbav:"agent_version,omitempty"`
	Build        string   `dynamodbav:"build,omitempty"`
	MetaData     []string `dynamodbav:"meta_data,omitempty"`
	Features     []string `dynamodbav:"features,omitempty"`
	// Connected is whether its last connect is later than its last
	// disconnect.
	Connected      bool   `dynamodbav:"connected"`
	ConnectedAt    string `dynamodbav:"connected_at,omitempty"`
	DisconnectedAt string `dynamodbav:"disconnected_at,omitempty"`
}

// AgentKey is the key of the agent id.
func AgentKey(id string) store.Key { return store.Key{PK: "AGENT#" + id, SK: "AGENT"} }

// Key implements Keyed.
func (a Agent) Key() store.Key { return AgentKey(a.ID) }

// Credential maps a token's hash to its subject: `CRED#<sha256 of token>`
// / `CRED`. It holds the hash, never the token (R27).
type Credential struct {
	// Hash is the token's SHA-256, in lower-case hex.
	Hash    string `dynamodbav:"hash"`
	Kind    string `dynamodbav:"kind"`
	Subject string `dynamodbav:"subject"`
	Scope   string `dynamodbav:"scope,omitempty"`
	// EnvID is the environment the credential belongs to, when it
	// belongs to one.
	EnvID string `dynamodbav:"env_id,omitempty"`
	// JobID is the job an acquisition or job token is for.
	JobID string `dynamodbav:"job_id,omitempty"`
	// Expiry is when the credential stops being accepted. It isn't the
	// table's TTL attribute: an expired credential is refused, then kept.
	Expiry    string `dynamodbav:"expiry,omitempty"`
	RevokedAt string `dynamodbav:"revoked_at,omitempty"`
	// Revocation says why it was revoked.
	Revocation string `dynamodbav:"revocation,omitempty"`
	// Pipelines are the slugs of the pipelines a native API token is
	// restricted to.
	Pipelines []string `dynamodbav:"pipelines,omitempty"`
}

// CredentialKey is the key of the credential whose token hashes to hash.
func CredentialKey(hash string) store.Key { return store.Key{PK: "CRED#" + hash, SK: "CRED"} }

// Key implements Keyed.
func (c Credential) Key() store.Key { return CredentialKey(c.Hash) }

// CredentialRef lists one of an environment's credentials in the
// environment's partition, `ENV#<envID>` / `CRED#<kind>#<sha256 of
// token>`, so a revocation finds every one with a consistent query.
type CredentialRef struct {
	EnvID string `dynamodbav:"env_id"`
	Kind  string `dynamodbav:"kind"`
	Hash  string `dynamodbav:"hash"`
}

// Key implements Keyed.
func (r CredentialRef) Key() store.Key {
	return store.Key{PK: "ENV#" + r.EnvID, SK: "CRED#" + r.Kind + "#" + r.Hash}
}

// LiveAgent names an environment's live agent access token,
// `ENV#<envID>` / `LIVE#agent`, so a registration replaces it with a
// condition on the one it read.
type LiveAgent struct {
	EnvID string `dynamodbav:"env_id"`
	Hash  string `dynamodbav:"hash"`
}

// LiveAgentKey is the key of envID's LiveAgent.
func LiveAgentKey(envID string) store.Key { return store.Key{PK: "ENV#" + envID, SK: "LIVE#agent"} }

// Key implements Keyed.
func (l LiveAgent) Key() store.Key { return LiveAgentKey(l.EnvID) }
