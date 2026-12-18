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
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf16"

	"golang.org/x/sync/singleflight"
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

// The session tags a session carries. TagBranch is the build's branch,
// absent when a tag value can't hold it (TagValue), and TagPullRequest is
// "true" for a build a pull request started and "false" otherwise, so a
// policy can grant to the default branch with both.
const (
	TagJob         = "thresh:job"
	TagPipeline    = "thresh:pipeline"
	TagQueue       = "thresh:queue"
	TagBranch      = "thresh:branch"
	TagPullRequest = "thresh:pull_request"
)

// tagValue is what an STS session tag's value may be: at most 256
// letters, separators, numbers and _.:/=+-@
// (https://docs.aws.amazon.com/STS/latest/APIReference/API_Tag.html).
var tagValue = regexp.MustCompile(`^[\p{L}\p{Z}\p{N}_.:/=+\-@]{0,256}$`)

// TagValue reports whether s can be a session tag's value as it is: it
// matches tagValue, is at most 256 UTF-16 code units as well as 256 code
// points, since the reference doesn't say which it counts, and has no
// space at either end that a reader might trim.
func TagValue(s string) bool {
	return tagValue.MatchString(s) && len(utf16.Encode([]rune(s))) <= 256 && strings.TrimSpace(s) == s
}

// Tags are the session tags of j's session. A branch a tag can't hold is
// left out, never shortened, so no grant naming a branch matches it.
func Tags(j Job) map[string]string {
	t := map[string]string{TagJob: j.ID, TagPipeline: j.PipelineSlug, TagQueue: j.QueueKey, TagPullRequest: strconv.FormatBool(j.PullRequest)}
	if j.Branch != "" && TagValue(j.Branch) {
		t[TagBranch] = j.Branch
	}
	return t
}

var (
	// ErrConfig means a configuration that can't issue sessions.
	ErrConfig = errors.New("workload: invalid configuration")
	// ErrNotFound means there is no such job.
	ErrNotFound = errors.New("workload: no such job")
)

// Job is what a session is issued for.
type Job struct {
	ID string
	// PipelineID names the pipeline whose cache prefix the session
	// reaches.
	PipelineID   string
	PipelineSlug string
	QueueKey     string
	// Branch is its build's branch, and PullRequest whether a pull
	// request started its build, both as the build records them.
	Branch      string
	PullRequest bool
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
	// CacheBucket is the cache's blob store, whose <pipelineID>/ prefix
	// is the job's pipeline's (docs/security.md "Isolation" item 4).
	CacheBucket string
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
	if c.Bucket == "" || c.CacheBucket == "" {
		return fmt.Errorf("%w: no bucket or no cache bucket", ErrConfig)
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

// Policy is the session policy for j. A session's permissions are its
// role's intersected with the policy, so the policy allows everything
// outside Thresh's buckets and parameters, which the role alone decides,
// and inside them only the job's own: the bucket's jobs/<jobID>/ prefix,
// the cache bucket's <pipelineID>/ prefix, and the parameters under
// /thresh/jobs/<jobID>/. The role must grant nothing on Thresh's other
// resources, its table, queues and keys, which the policy leaves to it
// (docs/security.md "Workload identity").
func Policy(c Config, j Job) (string, error) {
	if err := c.Validate(); err != nil {
		return "", err
	}
	if j.ID == "" || j.PipelineID == "" {
		return "", fmt.Errorf("%w: job %q of pipeline %q", ErrNotFound, j.ID, j.PipelineID)
	}
	partition, account, _ := c.role()
	jobID := j.ID
	bucket := "arn:" + partition + ":s3:::" + c.Bucket
	caches := "arn:" + partition + ":s3:::" + c.CacheBucket
	params := "arn:" + partition + ":ssm:*:" + account + ":parameter/thresh/"
	prefix := "jobs/" + jobID + "/"
	cachePrefix := j.PipelineID + "/"
	b, err := json.Marshal(struct {
		Version   string      `json:"Version"`
		Statement []statement `json:"Statement"`
	}{"2012-10-17", []statement{
		{Sid: "OutsideThresh", Effect: "Allow", Action: "*", NotResource: []string{bucket, bucket + "/*", caches, caches + "/*", params + "*"}},
		{
			Sid: "JobObjects", Effect: "Allow", Resource: bucket + "/" + prefix + "*",
			Action: []string{"s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"},
		},
		{
			Sid: "JobListing", Effect: "Allow", Action: "s3:ListBucket", Resource: bucket,
			Condition: map[string]any{"StringLike": map[string]string{"s3:prefix": prefix + "*"}},
		},
		{
			// The agent's cache store reads, writes and refreshes blobs by
			// copying each onto itself.
			Sid: "PipelineCache", Effect: "Allow", Resource: caches + "/" + cachePrefix + "*",
			Action: []string{"s3:GetObject", "s3:PutObject", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"},
		},
		{
			// S3 answers a GetObject or HeadObject of a missing key 404
			// only to a caller with ListBucket on the bucket, and 403
			// otherwise; the agent expires an entry only on a 404. Those
			// requests carry no s3:prefix, so the grant can't be narrowed
			// to the pipeline's prefix, and a job may list the archives'
			// names in the whole bucket, never read another pipeline's.
			Sid: "CacheListing", Effect: "Allow", Action: "s3:ListBucket", Resource: caches,
		},
		{
			// GetParametersByPath is authorized on the path's own ARN, which
			// has no trailing slash, and the rest on each parameter's.
			Sid: "JobParameters", Effect: "Allow", Resource: []string{params + "jobs/" + jobID, params + prefix + "*"},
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
	// flight joins concurrent requests for one job's new session into one
	// AssumeRole call.
	flight singleflight.Group
}

func (i *Issuer) now() time.Time {
	if i.Now != nil {
		return i.Now()
	}
	return time.Now()
}

// IssueFor returns j's session: the one kept for it while it has more
// than Refresh to run, or a new one, which concurrent callers for j share.
func (i *Issuer) IssueFor(ctx context.Context, j Job) (Session, error) {
	if s, ok := i.cached(j.ID); ok {
		return s, nil
	}
	// The call runs on the first caller's ctx; when that is canceled the
	// callers waiting on it get its error, and their SDKs ask again.
	v, err, _ := i.flight.Do(j.ID, func() (any, error) {
		if s, ok := i.cached(j.ID); ok {
			return s, nil
		}
		return i.assume(ctx, j)
	})
	if err != nil {
		return Session{}, err
	}
	return v.(Session), nil
}

// cached returns the session kept for the job id while it has more than
// Refresh to run.
func (i *Issuer) cached(id string) (Session, bool) {
	i.mu.Lock()
	defer i.mu.Unlock()
	s, ok := i.cache[id]
	return s, ok && i.now().Before(s.Expiration.Add(-Refresh))
}

// assume calls AssumeRole for j and keeps the session, dropping the
// expired ones.
func (i *Issuer) assume(ctx context.Context, j Job) (Session, error) {
	now := i.now()
	policy, err := Policy(i.Config, j)
	if err != nil {
		return Session{}, err
	}
	s, err := i.STS.AssumeRole(ctx, Request{
		RoleARN: i.Config.RoleARN, SessionName: SessionName(j), Policy: policy, Duration: Duration(now, j),
		Tags: Tags(j),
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
