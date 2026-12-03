// Package dag holds a build's step graph and Buildkite's rules for it:
// which jobs may run, which wait, which a failed dependency stops, and what
// state the build is in. The rules are pure functions of the graph and the
// jobs' states, so evaluating the same states again gives the same answer
// (R20), and the reactor only loads, evaluates and writes.
//
// The semantics are Buildkite's, from its documentation's
// pages/pipelines/configure: depends_on.md, step_types/wait_step.md,
// step_types/block_step.md, step_types/input_step.md,
// step_types/group_step.md, soft_fail.md and command_step.md's
// cancel_on_build_failing. Where Thresh's states differ from Buildkite's,
// docs/adr/0002-execution-model.md decides: a job a failed dependency stops
// becomes skipped there, where Buildkite says waiting_failed.
//
// The package doesn't import internal/pipeline; that package builds a
// graph from its model with pipeline.Graph.
package dag
