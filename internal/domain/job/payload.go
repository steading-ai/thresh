package job

import (
	"encoding/json"
	"fmt"
	"maps"
	"net/url"
	"strconv"
	"strings"

	"github.com/steading-ai/thresh/internal/domain/targeting"
	"github.com/steading-ai/thresh/internal/pipeline"
)

// Org is the organization configuration every payload carries.
type Org struct {
	Slug string
	// ChunksMaxSizeBytes must be positive: 0 strands a started job
	// (docs/specs/008-job-logs.md).
	ChunksMaxSizeBytes    uint64
	ChunksIntervalSeconds int
	LogMaxSizeBytes       uint64
	// Timeouts are the operator's command step timeouts, which cap every
	// pipeline's (R13).
	Timeouts Timeouts
	// CredentialsURL is the edge's workload-identity credential endpoint,
	// an https URL; empty when the deployment gives jobs no AWS
	// credentials (docs/security.md "Workload identity").
	CredentialsURL string
	// CacheStore is where the agent keeps the cache's archives, which a
	// job reaches with its workload identity.
	CacheStore CacheStore
}

// CacheStore is the S3 bucket holding the cache's archives
// (docs/specs/013-cache.md "Blob store transfers").
type CacheStore struct {
	Bucket string
	// Endpoint is the S3 endpoint jobs reach the bucket at, which the URL
	// then addresses path-style; empty for AWS's own.
	Endpoint string
	// Region is the bucket's region. The agent takes us-east-1 for a URL
	// that names none, whatever the job's AWS configuration says.
	Region string
}

// URL is the agent's --cache-store-url for a job of pipelineID: the
// pipeline's prefix of the bucket, the only one its session reaches
// (docs/security.md "Workload identity").
func (c CacheStore) URL(pipelineID string) string {
	q := url.Values{}
	if c.Region != "" {
		q.Set("region", c.Region)
	}
	if c.Endpoint != "" {
		q.Set("endpoint", c.Endpoint)
		q.Set("use_path_style", "true")
	}
	u := url.URL{Scheme: "s3", Host: c.Bucket, Path: "/" + pipelineID, RawQuery: q.Encode()}
	return u.String()
}

// The variables that point the agent's cache commands at the cluster's
// default registry and at the pipeline's cache store.
const (
	CacheRegistryVar = "BUILDKITE_AGENT_CACHE_REGISTRY"
	CacheStoreURLVar = "BUILDKITE_AGENT_CACHE_STORE_URL"
)

// The variables that point the AWS SDKs' container credential provider at
// the edge's credential endpoint, with the job token
// (docs/security.md "Workload identity").
const (
	CredentialsURIVar   = "AWS_CONTAINER_CREDENTIALS_FULL_URI"
	CredentialsTokenVar = "AWS_CONTAINER_AUTHORIZATION_TOKEN"
)

// ChunksMaxSizeBytes is the log chunk size docs/adr/0008-log-storage.md
// chooses.
const ChunksMaxSizeBytes = 1 << 20

// Payload is the job payload acquire answers, an `api.Job`
// (docs/specs/006-job-acquisition.md "Wire format").
type Payload struct {
	ID                    string            `json:"id"`
	Env                   map[string]string `json:"env"`
	Step                  map[string]any    `json:"step"`
	Token                 string            `json:"token"`
	ChunksMaxSizeBytes    uint64            `json:"chunks_max_size_bytes"`
	ChunksIntervalSeconds int               `json:"chunks_interval_seconds"`
	LogMaxSizeBytes       uint64            `json:"log_max_size_bytes"`
	Priority              int32             `json:"priority"`
}

// required are the variables the bootstrap exits 1 without
// (docs/specs/006-job-acquisition.md "Variables the bootstrap requires").
var required = []string{
	"BUILDKITE_JOB_ID", "BUILDKITE_REPO", "BUILDKITE_COMMIT", "BUILDKITE_BRANCH", "BUILDKITE_AGENT_NAME",
	"BUILDKITE_ORGANIZATION_SLUG", "BUILDKITE_PIPELINE_SLUG", "BUILDKITE_PIPELINE_PROVIDER",
}

// NewPayload builds j's payload. The step's env comes first, so the
// variables Thresh sets win over a step's, among them a
// BUILDKITE_AGENT_META_DATA_* variable for each of the queue's tags
// (targeting.MetaData), and, on a queue with workload identity, the
// variables that point the AWS SDKs at the credential endpoint and the
// agent's cache commands at the pipeline's cache store. It fails
// when the job has no queue, a variable the bootstrap requires would be
// empty, or the queue has workload identity and the deployment no
// credential endpoint.
func NewPayload(org Org, j Job, c Context, token string) (Payload, error) {
	step := c.Step
	env := map[string]string{}
	for k, v := range step.Env {
		env[k] = v
	}
	commit := c.Build.Commit
	if commit == "" {
		commit = "HEAD"
	}
	branch := c.Build.Branch
	if branch == "" {
		branch = c.Pipeline.DefaultBranch
	}
	provider := c.Pipeline.Provider
	if provider == "" {
		provider = "git"
	}
	if c.Queue.Key == "" {
		return Payload{}, fmt.Errorf("job %s has no queue", j.ID)
	}
	retries := uint64(0)
	if j.Attempt > 1 {
		retries = j.Attempt - 1
	}
	command := ""
	if step.Command != nil {
		command = step.Command.Command
	}
	for k, v := range map[string]string{
		// Always true in a Buildkite job
		// (https://buildkite.com/docs/pipelines/configure/environment-variables).
		"BUILDKITE":                         "true",
		"CI":                                "true",
		"BUILDKITE_JOB_ID":                  j.ID,
		"BUILDKITE_BUILD_ID":                c.Build.ID,
		"BUILDKITE_BUILD_NUMBER":            strconv.FormatUint(c.Build.Number, 10),
		"BUILDKITE_STEP_ID":                 j.StepID,
		"BUILDKITE_STEP_KEY":                step.Key,
		"BUILDKITE_LABEL":                   step.Label,
		"BUILDKITE_COMMAND":                 command,
		"BUILDKITE_REPO":                    c.Pipeline.Repository,
		"BUILDKITE_COMMIT":                  commit,
		"BUILDKITE_BRANCH":                  branch,
		"BUILDKITE_MESSAGE":                 c.Build.Message,
		"BUILDKITE_PIPELINE_ID":             c.Pipeline.ID,
		"BUILDKITE_PIPELINE_SLUG":           c.Pipeline.Slug,
		"BUILDKITE_PIPELINE_PROVIDER":       provider,
		"BUILDKITE_PIPELINE_DEFAULT_BRANCH": c.Pipeline.DefaultBranch,
		"BUILDKITE_ORGANIZATION_SLUG":       org.Slug,
		"BUILDKITE_AGENT_NAME":              c.AgentName,
		"BUILDKITE_RETRY_COUNT":             strconv.FormatUint(retries, 10),
		"BUILDKITE_TIMEOUT":                 timeoutVar(j.TimeoutMinutes),
	} {
		env[k] = v
	}
	maps.Copy(env, targeting.MetaData(c.Queue))
	if c.Queue.Template.WorkloadIdentity {
		if org.CredentialsURL == "" {
			return Payload{}, fmt.Errorf("job %s: queue %s gives its jobs workload identity, and the edge has no credential endpoint", j.ID, c.Queue.Key)
		}
		env[CredentialsURIVar] = org.CredentialsURL
		env[CredentialsTokenVar] = "Token " + token
		if org.CacheStore.Bucket != "" && j.PipelineID != "" {
			env[CacheRegistryVar] = "~"
			env[CacheStoreURLVar] = org.CacheStore.URL(j.PipelineID)
		}
	}
	if len(step.ArtifactPaths) > 0 {
		env["BUILDKITE_ARTIFACT_PATHS"] = strings.Join(step.ArtifactPaths, ";")
	}
	if len(step.Plugins) > 0 {
		plugins, err := json.Marshal(step.Plugins)
		if err != nil {
			return Payload{}, fmt.Errorf("job %s: plugins: %w", j.ID, err)
		}
		env["BUILDKITE_PLUGINS"] = string(plugins)
	}
	for _, k := range required {
		if env[k] == "" {
			return Payload{}, fmt.Errorf("job %s: %s would be empty", j.ID, k)
		}
	}
	return Payload{
		ID: j.ID, Env: env, Step: commandStep(step), Token: token,
		ChunksMaxSizeBytes: org.ChunksMaxSizeBytes, ChunksIntervalSeconds: org.ChunksIntervalSeconds,
		LogMaxSizeBytes: org.LogMaxSizeBytes, Priority: j.Priority,
	}, nil
}

// commandStep is the step as a go-pipeline CommandStep decodes it
// (docs/specs/006-job-acquisition.md "step"). It carries secrets only
// when the step has some, since a null fails the decode, and in the
// object-array form, which the agent passes on to its bootstrap as it is
// (docs/specs/012-secrets-oidc-repository-credentials.md "Step secrets in
// the job payload").
func commandStep(s pipeline.Step) map[string]any {
	out := map[string]any{}
	if s.Key != "" {
		out["key"] = s.Key
	}
	if s.Label != "" {
		out["label"] = s.Label
	}
	if s.Command != nil {
		out["command"] = s.Command.Command
		if s.Command.Signature != nil {
			out["signature"] = s.Command.Signature
		}
	}
	if len(s.Env) > 0 {
		out["env"] = s.Env
	}
	if len(s.Plugins) > 0 {
		out["plugins"] = s.Plugins
	}
	if len(s.ArtifactPaths) > 0 {
		out["artifact_paths"] = s.ArtifactPaths
	}
	if secrets, _ := s.Raw["secrets"].([]any); len(secrets) > 0 {
		out["secrets"] = secrets
	}
	return out
}

// timeoutVar is BUILDKITE_TIMEOUT: the job's timeout in minutes, or false
// for a job with none.
func timeoutVar(minutes int) string {
	if minutes <= 0 {
		return "false"
	}
	return strconv.Itoa(minutes)
}
