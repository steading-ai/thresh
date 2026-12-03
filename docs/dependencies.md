# Step dependencies and build state

`internal/pipeline/dag` decides which of a build's jobs may run, which wait, which a failed dependency stops, and what state the build is in. It follows Buildkite's documentation, `pages/pipelines/configure` in buildkite/docs: `depends_on.md`, `step_types/wait_step.md`, `step_types/block_step.md`, `step_types/input_step.md`, `step_types/group_step.md`, `soft_fail.md`, and `step_types/command_step.md` for `cancel_on_build_failing`. This page states the rules as Thresh implements them, and the choices Thresh makes where those pages say nothing or Thresh's states differ.

## The graph

`pipeline.Graph` builds a build's graph once, when the pipeline is created or uploaded, from the validated model. A step whose `if` or `branches` excludes it makes no node, and neither does a step whose `skip` attribute is set. A dependency on such a step is ignored, as Buildkite treats a skipped step as satisfied.

Each step depends on:

- the steps its `depends_on` names, when it sets `depends_on`, even to nothing;
- otherwise, the nearest preceding `wait` or `block` step in its list.

A `wait` or `block` step depends on every step since the previous one, and on that one, so it waits for every step above it. An `input` step depends only on what it names, and no step depends on it implicitly. A wait step directly before a block step loses its `continue_on_failure`, as `step_types/_block_wait.md` describes.

A group is a unit. A step that depends on a group, or a wait after one, waits for all of its steps. The steps in a group chain on the group's own wait steps, and each also has the group's dependencies.

Waits and groups have no jobs. Their outcomes are derived from the steps they depend on, so a stored wait never needs an agent to finish.

## Readiness

Each dependency of a step has an outcome once all of its jobs end:

| Dependency's jobs | Outcome | Satisfies the step |
|---|---|---|
| passed, soft-failed, or unblocked | passed | always |
| failed, timed out, lost, expired, or broken | failed | when the edge allows failure |
| skipped because their own dependency failed | not run | when the edge allows failure |
| canceled | canceled | never |

An edge allows failure when the dependency sets `allow_failure`, or when the step sets `allow_dependency_failure`. A `wait` step with `continue_on_failure` also passes a failed dependency, but not one that didn't run or was canceled.

A step whose dependencies are all satisfied becomes runnable, or blocked if it is a `block` or `input` step. A step with an unsatisfied dependency is stopped. A step with a dependency still unfinished waits.

The reactor evaluates the whole graph after each job ends. One evaluation stops every step downstream of a failure. The evaluation is a function of the jobs' states alone, so evaluating the same states again decides the same things (R20).

## Build state

After the decisions are carried out:

- a build with active jobs stays `scheduled` or `running`, and becomes `failing` once a job fails;
- a build with no active job and a blocked one is `blocked`, unless a job failed, which makes it `failed`. Its `blocked_state` is the most severe of the blocked steps': `failed`, then `running`, then `passed`;
- a build whose jobs have all ended is `passed`, or `failed` if any job failed, was broken, didn't run or was canceled. A failure that a dependent allows still fails the build;
- a build with no jobs doesn't run.

Once the build is failing, the unfinished jobs of every step that sets `cancel_on_build_failing` are canceled, in the same evaluation that sees the failure.

## Where Thresh differs from Buildkite

- **A stopped step's job is `skipped`.** Buildkite leaves a step a failed dependency stops in `waiting_failed`. Thresh has no such state; `docs/adr/0002-execution-model.md` sends the job through `dependency_failed` to `skipped`. Dependents still count it as not run, so `allow_failure` lets them run, as `depends_on.md` describes for `waiting_failed`.
- **Blocked jobs of a failed build stay blocked.** Buildkite moves them to `blocked_failed`. Thresh leaves them `blocked`, and the unblock use case refuses any job whose build has ended.
- **An expired dependency counts as failed.** `depends_on.md` lists canceled and expired together as not satisfied, and says only of a canceled job that `allow_dependency_failure` doesn't run its dependents. Thresh lets `allow_dependency_failure` cover an expired dependency.
- **A canceled job fails the build.** The pages don't say what one canceled job does to a build that isn't itself canceled.
- **`continue_on_failure` passes failures, not steps that didn't run.** `wait_step.md`'s examples show a regular wait after a failure stopping a later `continue_on_failure` wait. Thresh applies that to any dependency that didn't run.
- **A field's `format` is RE2.** Buildkite follows the HTML `pattern` attribute, whose syntax is JavaScript's. Thresh anchors the format at both ends and refuses, at upload, one RE2 can't compile.
- **A step with `skip` makes no job.** Buildkite shows it as a broken job with the skip reason. Its dependents run in both.
