// Package targeting decides which queue a job runs on, from its step's
// agents rules and its pipeline's default rules, and what environment to
// provision for it (docs/adr/0002-execution-model.md). Thresh dispatches
// to no fleet: an environment's tags are its queue's template tags plus
// `queue=<key>`, and a job matches a queue when that queue's tags satisfy
// every rule.
//
// The rules follow Buildkite's agent targeting
// (https://buildkite.com/docs/agent/cli/reference/start#agent-targeting):
// rules are ANDed, `queue` names the queue and its absence means the
// cluster's default queue, and a value of `*` or no value means the tag
// merely exists, with no partial wildcards. Three choices the docs leave
// open:
//
//   - A step's rules merge over its pipeline's key by key, the step's
//     value winning, rather than replacing them whole. The docs apply the
//     pipeline's "default agent properties" to every step "unless they
//     are overridden by the step itself", which reads per property
//     (https://buildkite.com/docs/pipelines/configure/defining-steps#step-defaults).
//   - Tag names and values match case-sensitively, as agent tags are
//     stored as given.
//   - A tag's `BUILDKITE_AGENT_META_DATA_<NAME>` variable is named by
//     config.TagVariable, so the name is a shell variable.
package targeting

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/exec"
)

// queueTag is the rule and tag that name a queue.
const queueTag = "queue"

// Rules are agents rules: tag name to the value it must have, where `*`
// or the empty string requires only that the tag exists.
type Rules map[string]string

func (r Rules) String() string {
	parts := make([]string, 0, len(r))
	for _, k := range slices.Sorted(maps.Keys(r)) {
		v := r[k]
		if v == "" {
			v = "*"
		}
		parts = append(parts, k+"="+v)
	}
	return "{" + strings.Join(parts, " ") + "}"
}

// Merge returns the rules a step runs with: its pipeline's, with the
// step's own replacing any of the same name.
func Merge(step, pipeline map[string]string) Rules {
	out := Rules{}
	maps.Copy(out, pipeline)
	maps.Copy(out, step)
	return out
}

// Cluster is a cluster's queues, as Resolve reads them.
type Cluster struct {
	ID     string
	Queues []config.Queue
}

// ErrUnplaced is matched by every reason a job has no queue.
var ErrUnplaced = errors.New("targeting: no queue")

// NoMatchingQueue is rules that no queue of the cluster satisfies: no
// queue names its queue rule's tags, or it names none and the cluster has
// no default queue.
type NoMatchingQueue struct {
	Rules Rules
}

func (e *NoMatchingQueue) Error() string {
	return fmt.Sprintf("no queue matches the agents rules %s", e.Rules)
}

// Is makes a *NoMatchingQueue match ErrUnplaced.
func (e *NoMatchingQueue) Is(target error) bool { return target == ErrUnplaced }

// QueueNotInCluster is a queue rule naming a key the cluster has no
// queue for.
type QueueNotInCluster struct {
	Queue     string
	ClusterID string
}

func (e *QueueNotInCluster) Error() string {
	return fmt.Sprintf("cluster %s has no queue %q", e.ClusterID, e.Queue)
}

// Is makes a *QueueNotInCluster match ErrUnplaced.
func (e *QueueNotInCluster) Is(target error) bool { return target == ErrUnplaced }

// Resolve returns the queue of c that runs a step with stepAgents in a
// pipeline with pipelineAgents. A queue rule naming a key picks that
// queue; one of `*` picks the first queue the other rules match, the
// default first and then by key; no queue rule picks the default queue.
// It fails with a *QueueNotInCluster when the queue rule names a key c
// has no queue for, and with a *NoMatchingQueue when the queue it picks
// doesn't satisfy the other rules, none does, or it needs the default and
// c has none.
func Resolve(c Cluster, stepAgents, pipelineAgents map[string]string) (config.Queue, error) {
	return ResolveRules(c, Merge(stepAgents, pipelineAgents))
}

// ResolveRules is Resolve for rules already merged.
func ResolveRules(c Cluster, rules Rules) (config.Queue, error) {
	var candidates []config.Queue
	switch key, named := rules[queueTag]; {
	case named && key != "" && key != "*":
		i := slices.IndexFunc(c.Queues, func(q config.Queue) bool { return q.Key == key })
		if i < 0 {
			return config.Queue{}, &QueueNotInCluster{Queue: key, ClusterID: c.ID}
		}
		candidates = c.Queues[i : i+1]
	case named:
		candidates = slices.SortedFunc(slices.Values(c.Queues), func(a, b config.Queue) int {
			switch {
			case a.Default != b.Default && a.Default:
				return -1
			case a.Default != b.Default:
				return 1
			}
			return strings.Compare(a.Key, b.Key)
		})
	default:
		candidates = slices.DeleteFunc(slices.Clone(c.Queues), func(q config.Queue) bool { return !q.Default })
	}
	for _, q := range candidates {
		if Matches(rules, Tags(q)) {
			return q, nil
		}
	}
	return config.Queue{}, &NoMatchingQueue{Rules: rules}
}

// Tags are the tags q's environments have: its template's, and its key
// as queue.
func Tags(q config.Queue) map[string]string {
	tags := make(map[string]string, len(q.Template.Tags)+1)
	maps.Copy(tags, q.Template.Tags)
	tags[queueTag] = q.Key
	return tags
}

// Matches reports whether tags satisfy every rule.
func Matches(rules Rules, tags map[string]string) bool {
	for k, want := range rules {
		have, ok := tags[k]
		if !ok || (want != "" && want != "*" && have != want) {
			return false
		}
	}
	return true
}

// metaDataPrefix names the variables that carry an agent's tags into its
// jobs.
const metaDataPrefix = "BUILDKITE_AGENT_META_DATA_"

// MetaData is the BUILDKITE_AGENT_META_DATA_* variables of a job that
// runs on q: one for each of its tags, queue included, as a job sees the
// tags of the agent it ran on.
func MetaData(q config.Queue) map[string]string {
	tags := Tags(q)
	env := make(map[string]string, len(tags))
	for k, v := range tags {
		env[metaDataPrefix+config.TagVariable(k)] = v
	}
	return env
}

// tagsVar is the agent's own variable for its tags.
const tagsVar = "BUILDKITE_AGENT_TAGS"

// Job is what EnvSpecFor reads of a job attempt and the environment
// reserved for it.
type Job struct {
	ID    string
	EnvID string
	// Deadline is when the environment must be gone, from the job's
	// timeout and the environment's lifetime.
	Deadline time.Time
}

// EnvSpecFor is the environment spec for j on q: q's template, and q's
// tags other than queue as the agent's, given in its BUILDKITE_AGENT_TAGS.
// The queue's key is the spec's Queue, which the environment passes as
// the agent's --queue: the agent exits when its tags carry queue= too
// (docs/adr/0002-execution-model.md). The caller adds the endpoint and
// the bootstrap credential. It passes on the template's backend name and
// depends on no backend (R4).
func EnvSpecFor(q config.Queue, j Job) exec.EnvSpec {
	tags := Tags(q)
	delete(tags, queueTag)
	var env map[string]string
	if len(tags) > 0 {
		pairs := make([]string, 0, len(tags))
		for _, k := range slices.Sorted(maps.Keys(tags)) {
			pairs = append(pairs, k+"="+tags[k])
		}
		env = map[string]string{tagsVar: strings.Join(pairs, ",")}
	}
	r := q.Template.Resources
	return exec.EnvSpec{
		ID: j.EnvID, JobID: j.ID, Queue: q.Key,
		Template: exec.Template{Backend: q.Template.Backend, Image: q.Template.Image, Resources: exec.Resources{
			MilliCPU: r.MilliCPU, MemoryMiB: r.MemoryMiB, DiskMiB: r.DiskMiB, Arch: r.Arch,
		}},
		Env:      env,
		Deadline: j.Deadline,
	}
}
