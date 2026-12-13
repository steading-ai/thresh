// Package build holds the use cases that act on a build's steps.
package build

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/pipeline/dag"
)

var (
	// ErrNotBlocked is returned for a job that isn't waiting to be
	// unblocked, such as a block step a failed dependency stopped.
	ErrNotBlocked = errors.New("the job isn't blocked")
	// ErrBuildEnded is returned for a job whose build has ended or is
	// being canceled, which Buildkite doesn't unblock
	// (step_types/block_step.md).
	ErrBuildEnded = errors.New("the build has ended or is being canceled")
	// ErrLifetimeReached is returned for a job whose build has reached its
	// maximum lifetime, which is ErrBuildEnded too.
	ErrLifetimeReached = fmt.Errorf("%w: it has reached its maximum lifetime", ErrBuildEnded)
)

// FieldError is one field's problem with the values given.
type FieldError struct {
	Key     string
	Message string
}

func (e *FieldError) Error() string { return e.Key + " " + e.Message }

// FieldErrors is every field's problem.
type FieldErrors []*FieldError

func (es FieldErrors) Error() string {
	msgs := make([]string, len(es))
	for i, e := range es {
		msgs[i] = e.Error()
	}
	return strings.Join(msgs, "; ")
}

// Unblocked is the result of unblocking a job.
type Unblocked struct {
	Job     state.Versioned[state.JobState]
	Effects []state.Effect
	// MetaData is the build meta-data the fields set, each under its
	// field's key.
	MetaData map[string]string
}

// Unblock unblocks a block or input step's job in a build in state b, with
// values for the step's fields. A field not given takes its default; a
// select field with multiple set takes its options separated by newlines,
// as Buildkite stores them in meta-data (step_types/block_step.md).
func Unblock(b state.BuildState, job state.Versioned[state.JobState], step dag.Node, values map[string]string) (Unblocked, error) {
	switch b {
	case state.BuildScheduled, state.BuildRunning, state.BuildFailing, state.BuildBlocked:
	default:
		return Unblocked{}, ErrBuildEnded
	}
	if job.State != state.JobBlocked {
		return Unblocked{}, ErrNotBlocked
	}
	meta, err := check(step.Fields, values)
	if err != nil {
		return Unblocked{}, err
	}
	next, effects, err := state.Job.Apply(job, state.JobUnblock)
	if err != nil {
		return Unblocked{}, fmt.Errorf("unblock: %w", err)
	}
	return Unblocked{Job: next, Effects: effects, MetaData: meta}, nil
}

// check validates values against fields and returns the meta-data they
// set.
func check(fields []dag.Field, values map[string]string) (map[string]string, error) {
	var errs FieldErrors
	add := func(key, format string, args ...any) {
		errs = append(errs, &FieldError{Key: key, Message: fmt.Sprintf(format, args...)})
	}
	meta := map[string]string{}
	known := map[string]bool{}
	for _, f := range fields {
		known[f.Key] = true
		v, given := values[f.Key]
		if !given {
			v = strings.Join(f.Default, "\n")
		}
		switch f.Kind {
		case dag.TextField:
			v = strings.ReplaceAll(v, "\r\n", "\n")
			switch {
			case strings.TrimSpace(v) == "":
				if f.Required {
					add(f.Key, "is required")
				}
			case f.Format != "":
				// pipeline.Validate compiled the format at upload.
				re, err := regexp.Compile(`^(?:` + f.Format + `)$`)
				if err != nil {
					add(f.Key, "has a format Thresh can't use: %v", err)
				} else if !re.MatchString(v) {
					add(f.Key, "doesn't match the format %s", f.Format)
				}
			}
		case dag.SelectField:
			var chosen []string
			if v != "" {
				chosen = strings.Split(v, "\n")
			}
			switch {
			case len(chosen) == 0:
				if f.Required {
					add(f.Key, "is required")
				}
			case len(chosen) > 1 && !f.Multiple:
				add(f.Key, "takes one option, not %d", len(chosen))
			}
			for _, c := range chosen {
				if !slices.Contains(f.Options, c) {
					add(f.Key, "has %q, which isn't one of its options", c)
				}
			}
		}
		meta[f.Key] = v
	}
	for _, k := range sortedKeys(values) {
		if !known[k] {
			add(k, "isn't one of the step's fields")
		}
	}
	if len(errs) > 0 {
		return nil, errs
	}
	return meta, nil
}

func sortedKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}
