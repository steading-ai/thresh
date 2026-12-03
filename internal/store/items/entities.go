package items

import (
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
	// JobsOpen counts the build's non-terminal jobs.
	JobsOpen  int    `dynamodbav:"jobs_open"`
	Commit    string `dynamodbav:"commit,omitempty"`
	Branch    string `dynamodbav:"branch,omitempty"`
	Message   string `dynamodbav:"message,omitempty"`
	CreatedAt string `dynamodbav:"created_at,omitempty"`
}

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
	QueueID    string         `dynamodbav:"queue_id,omitempty"`
	Priority   int32          `dynamodbav:"priority"`
	EnvID      string         `dynamodbav:"env_id,omitempty"`
	// RetryOf is the job this attempt retries.
	RetryOf     string `dynamodbav:"retry_of,omitempty"`
	ScheduledAt string `dynamodbav:"scheduled_at,omitempty"`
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
	ID      string         `dynamodbav:"id"`
	JobID   string         `dynamodbav:"job_id"`
	QueueID string         `dynamodbav:"queue_id,omitempty"`
	State   state.EnvState `dynamodbav:"state"`
	Version state.Version  `dynamodbav:"version"`
	VCPU    int            `dynamodbav:"vcpu,omitempty"`
	Memory  int            `dynamodbav:"memory,omitempty"`
	// AgentID is the agent its first registration created.
	AgentID string `dynamodbav:"agent_id,omitempty"`
	// HeartbeatAt is its agent's last heartbeat.
	HeartbeatAt string `dynamodbav:"heartbeat_at,omitempty"`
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
