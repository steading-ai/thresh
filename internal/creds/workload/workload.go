// Package workload issues a job's AWS credentials: an STS session of the
// deployment's job-runner role, narrowed to the job by a session policy
// and named by session tags (docs/security.md "Workload identity", R28).
// The edge serves the session to the AWS SDKs' container credential
// provider; nothing here stores it.
package workload

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
)

// The session's limits (docs/security.md "Workload identity").
const (
	// MaxDuration is the longest session: role chaining caps one at an
	// hour.
	MaxDuration = time.Hour
	// MinDuration is the shortest session STS issues.
	MinDuration = 15 * time.Minute
	// MaxPolicy is the most characters a session policy takes.
	MaxPolicy = 2048
	// Refresh is how long before its expiry a cached session is replaced.
	Refresh = 5 * time.Minute
	// maxSessionName is the most characters a role session name takes.
	maxSessionName = 64
)

// The session tags a session carries.
const (
	TagJob      = "thresh:job"
	TagPipeline = "thresh:pipeline"
	TagQueue    = "thresh:queue"
)

var (
	// ErrConfig means a configuration that can't issue sessions.
	ErrConfig = errors.New("workload: invalid configuration")
	// ErrNotFound means there is no such job.
	ErrNotFound = errors.New("workload: no such job")
)

// Job is what a session is issued for.
type Job struct {
	ID           string
	PipelineSlug string
	QueueKey     string
	// TimeoutDue is when the job times out; zero for a job without a
	// timeout, or one not started.
	TimeoutDue time.Time
}

// Jobs reads what a job's session is issued for: items.WorkloadJobs.
type Jobs interface {
	// WorkloadJob returns the job, and whether its queue gives its jobs
	// workload identity, or an error wrapping ErrNotFound.
	WorkloadJob(ctx context.Context, id string) (Job, bool, error)
}

// Session is an STS session's credentials.
type Session struct {
	AccessKeyID     string
	SecretAccessKey string
	SessionToken    string
	Expiration      time.Time
}

// Request is one AssumeRole call.
type Request struct {
	RoleARN     string
	SessionName string
	Policy      string
	Tags        map[string]string
	Duration    time.Duration
}

// STS assumes roles: adapters/workload.STS.
type STS interface {
	AssumeRole(ctx context.Context, r Request) (Session, error)
}

// Config is the deployment's workload identity.
type Config struct {
	// RoleARN is the job-runner role, arn:<partition>:iam::<account>:role/<name>.
	RoleARN string
	// Bucket is Thresh's bucket, whose jobs/<jobID>/ prefix is the job's.
	Bucket string
}

// role is the partition and account RoleARN names.
func (c Config) role() (partition, account string, err error) {
	parts := strings.SplitN(c.RoleARN, ":", 6)
	if len(parts) != 6 || parts[0] != "arn" || parts[2] != "iam" || parts[4] == "" || !strings.HasPrefix(parts[5], "role/") {
		return "", "", fmt.Errorf("%w: role %q is not an IAM role ARN", ErrConfig, c.RoleARN)
	}
	return parts[1], parts[4], nil
}

// Validate reports a configuration that can't issue sessions.
func (c Config) Validate() error {
	if _, _, err := c.role(); err != nil {
		return err
	}
	if c.Bucket == "" {
		return fmt.Errorf("%w: no bucket", ErrConfig)
	}
	return nil
}

// statement is one statement of a policy.
type statement struct {
	Sid         string         `json:"Sid"`
	Effect      string         `json:"Effect"`
	Action      any            `json:"Action"`
	Resource    any            `json:"Resource,omitempty"`
	NotResource []string       `json:"NotResource,omitempty"`
	Condition   map[string]any `json:"Condition,omitempty"`
}

// Policy is the session policy for jobID. A session's permissions are its
// role's intersected with the policy, so the policy allows everything
// outside Thresh's bucket and parameters, which the role alone decides,
// and inside them only the job's own: the bucket's jobs/<jobID>/ prefix
// and the parameters under /thresh/jobs/<jobID>/.
func Policy(c Config, jobID string) (string, error) {
	partition, account, err := c.role()
	if err != nil {
		return "", err
	}
	if c.Bucket == "" {
		return "", fmt.Errorf("%w: no bucket", ErrConfig)
	}
	bucket := "arn:" + partition + ":s3:::" + c.Bucket
	params := "arn:" + partition + ":ssm:*:" + account + ":parameter/thresh/"
	prefix := "jobs/" + jobID + "/"
	b, err := json.Marshal(struct {
		Version   string      `json:"Version"`
		Statement []statement `json:"Statement"`
	}{"2012-10-17", []statement{
		{Sid: "OutsideThresh", Effect: "Allow", Action: "*", NotResource: []string{bucket, bucket + "/*", params + "*"}},
		{
			Sid: "JobObjects", Effect: "Allow", Resource: bucket + "/" + prefix + "*",
			Action: []string{"s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"},
		},
		{
			Sid: "JobListing", Effect: "Allow", Action: "s3:ListBucket", Resource: bucket,
			Condition: map[string]any{"StringLike": map[string]string{"s3:prefix": prefix + "*"}},
		},
		{
			Sid: "JobParameters", Effect: "Allow", Resource: params + prefix + "*",
			Action: []string{"ssm:GetParameter", "ssm:GetParameters", "ssm:GetParametersByPath", "ssm:PutParameter", "ssm:DeleteParameter"},
		},
	}})
	if err != nil {
		return "", err
	}
	if len(b) > MaxPolicy {
		return "", fmt.Errorf("%w: a session policy of %d characters, over %d", ErrConfig, len(b), MaxPolicy)
	}
	return string(b), nil
}

// Duration is how long a session issued at now for j lasts: the time to
// its timeout, at most MaxDuration and at least MinDuration, in whole
// seconds.
func Duration(now time.Time, j Job) time.Duration {
	d := MaxDuration
	if !j.TimeoutDue.IsZero() {
		d = min(d, j.TimeoutDue.Sub(now))
	}
	return max(d, MinDuration).Truncate(time.Second)
}

// SessionName is the role session name of j's sessions, which names the
// job in CloudTrail and in the session's ARN.
func SessionName(j Job) string {
	n := "thresh-job-" + j.ID
	if len(n) > maxSessionName {
		n = n[:maxSessionName]
	}
	return n
}

// Issuer issues jobs' sessions, each kept in memory until Refresh before
// it expires.
type Issuer struct {
	STS    STS
	Config Config
	// Now is the clock; time.Now when nil.
	Now func() time.Time

	mu    sync.Mutex
	cache map[string]Session
}

func (i *Issuer) now() time.Time {
	if i.Now != nil {
		return i.Now()
	}
	return time.Now()
}

// IssueFor returns j's session: the one kept for it while it has more
// than Refresh to run, or a new one.
func (i *Issuer) IssueFor(ctx context.Context, j Job) (Session, error) {
	now := i.now()
	i.mu.Lock()
	s, ok := i.cache[j.ID]
	i.mu.Unlock()
	if ok && now.Before(s.Expiration.Add(-Refresh)) {
		return s, nil
	}
	policy, err := Policy(i.Config, j.ID)
	if err != nil {
		return Session{}, err
	}
	s, err = i.STS.AssumeRole(ctx, Request{
		RoleARN: i.Config.RoleARN, SessionName: SessionName(j), Policy: policy, Duration: Duration(now, j),
		Tags: map[string]string{TagJob: j.ID, TagPipeline: j.PipelineSlug, TagQueue: j.QueueKey},
	})
	if err != nil {
		return Session{}, fmt.Errorf("workload: session for job %s: %w", j.ID, err)
	}
	i.mu.Lock()
	defer i.mu.Unlock()
	if i.cache == nil {
		i.cache = map[string]Session{}
	}
	for id, c := range i.cache {
		if !now.Before(c.Expiration) {
			delete(i.cache, id)
		}
	}
	i.cache[j.ID] = s
	return s, nil
}
