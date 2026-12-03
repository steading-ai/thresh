package pipeline

import (
	"maps"
	"strconv"
)

// JobSpec is one job a step makes.
type JobSpec struct {
	// Step is the step as this job runs it: its matrix values substituted,
	// its combination's soft_fail, and its parallel index in its env. It
	// shares what the job doesn't change with the step it came from, and is
	// that step when the job changes nothing.
	Step *Step `json:"step"`
	// Matrix is the job's combination, for a matrix step.
	Matrix Combination `json:"matrix,omitempty"`
	// Parallel is the job's place among a parallel step's jobs.
	Parallel *Parallel `json:"parallel,omitempty"`
}

// Parallel is a job's index among the Count jobs of its parallel step,
// from 0.
type Parallel struct {
	Job   int `json:"job"`
	Count int `json:"count"`
}

// The env a parallel step's jobs get, from parallel_builds.md.
const (
	EnvParallelJob      = "BUILDKITE_PARALLEL_JOB"
	EnvParallelJobCount = "BUILDKITE_PARALLEL_JOB_COUNT"
)

// Expand returns the jobs st makes, once its if has been evaluated: one
// per matrix combination, one per parallelism index, or else one. A group
// makes none. Paths in its errors are relative to st.
//
// Buildkite documents no env variable carrying a job's matrix values, so
// Expand sets none.
func Expand(st *Step) ([]JobSpec, error) {
	if st.Kind == KindGroup {
		return nil, nil
	}
	var errs Errors
	v := validator{errs: &errs, keys: map[string]string{}}
	v.matrixRules("", st)
	if st.Matrix != nil {
		v.matrixJobs("matrix", st.Matrix)
	}
	if st.Parallelism > 0 && (st.Kind == KindWait || st.Kind == KindBlock || st.Kind == KindInput) {
		errs.add("parallelism", "can't be set on a %s step, which makes one job", st.Kind)
	}
	if st.Parallelism > MaxUploadJobs {
		errs.add("parallelism", "makes %d jobs, over Buildkite's limit of %d per upload", st.Parallelism, MaxUploadJobs)
	}
	if err := errs.err(); err != nil {
		return nil, err
	}
	switch {
	case st.Matrix != nil:
		combos, _ := combinations(st.Matrix)
		jobs := make([]JobSpec, len(combos))
		for i, c := range combos {
			jobs[i] = JobSpec{Step: matrixJob(st, c), Matrix: c.values}
		}
		return jobs, nil
	case st.Parallelism > 0:
		n := st.Parallelism
		jobs := make([]JobSpec, n)
		for i := range n {
			job := *st
			job.Env = maps.Clone(st.Env)
			if job.Env == nil {
				job.Env = map[string]string{}
			}
			job.Env[EnvParallelJob] = strconv.Itoa(i)
			job.Env[EnvParallelJobCount] = strconv.Itoa(n)
			jobs[i] = JobSpec{Step: &job, Parallel: &Parallel{Job: i, Count: n}}
		}
		return jobs, nil
	}
	return []JobSpec{{Step: st}}, nil
}

// matrixJob returns st with c's values substituted where build_matrix.md
// says they substitute, and c's soft_fail.
func matrixJob(st *Step, c combo) *Step {
	job := *st
	job.Label = substitute(st.Label, c.values)
	if st.Command != nil {
		cmd := *st.Command
		cmd.Command = substitute(cmd.Command, c.values)
		job.Command = &cmd
	}
	if st.Env != nil {
		job.Env = make(map[string]string, len(st.Env))
		for k, val := range st.Env {
			job.Env[k] = substitute(val, c.values)
		}
	}
	if st.Agents != nil {
		job.Agents = make(map[string]string, len(st.Agents))
		for k, val := range st.Agents {
			job.Agents[substitute(k, c.values)] = substitute(val, c.values)
		}
	}
	if st.Plugins != nil {
		job.Plugins, _ = substituteAny(st.Plugins, c.values).([]any)
	}
	if c.softFail != nil {
		job.SoftFail = c.softFail
		if !c.softFail.All && len(c.softFail.ExitStatuses) == 0 {
			job.SoftFail = nil
		}
	}
	return &job
}
