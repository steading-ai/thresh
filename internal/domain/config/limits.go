package config

// Limits are the limits that apply to a pipeline's jobs on one queue, at
// each scope. Zero at a scope is no limit there.
type Limits struct {
	Queue    Limit
	Pipeline Limit
}

// Min is the tightest of l's limits, or 0 when none applies.
func (l Limits) Min() Limit { return tighter(l.Queue, l.Pipeline) }

// EffectiveLimits returns the limits that apply to p's jobs on q. declared
// is the environment limit p's own configuration asks for, or 0. It can
// only lower p's limit, never raise it, and never touches the queue's
// (R13, docs/adr/0005-capacity-and-scheduling.md, "Precedence"). It is
// not a step's concurrency, which limits a Buildkite concurrency group
// apart from capacity (R15).
func EffectiveLimits(p Pipeline, q Queue, declared Limit) Limits {
	return Limits{Queue: max(q.Limit, 0), Pipeline: tighter(p.Limit, declared)}
}

// tighter is the smaller of the limits that are set.
func tighter(a, b Limit) Limit {
	switch {
	case a <= 0:
		return max(b, 0)
	case b <= 0:
		return a
	default:
		return min(a, b)
	}
}
