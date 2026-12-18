# Pipeline features

What Thresh does with Buildkite pipeline step attributes whose behaviour differs from Buildkite's or isn't implemented. `docs/requirements.md` gives the requirements, and `internal/pipeline` parses and validates every attribute listed here.

## Concurrency groups (R15)

`concurrency`, in its integer form with `concurrency_group` and `concurrency_method` or as a map with `limit`, `group` and `method`, behaves as Buildkite's [Controlling concurrency](https://buildkite.com/docs/pipelines/configure/workflows/controlling-concurrency) describes: a group spans every pipeline, a job keeps the limit it was created with, `ordered` admits by scheduling time with the mixed-limit rule, `eager` lets ready jobs pass and respects priority, and a retry keeps its job's `scheduled_at`. A positive limit without a group fails validation with Buildkite's message. `docs/data-model.md` "Concurrency slot" gives the design.

These differ from Buildkite:

- `cancel_in_progress` is accepted and validated, but Thresh doesn't cancel blocking jobs for it: a job waiting for a slot waits for the jobs ahead of it to finish.
- A job behind a `block` or `input` step is queued in its group from its build's creation, so in an `ordered` group it holds back later jobs while its build waits to be unblocked. Buildkite adds such a job to the group only once the step is unblocked.
- Thresh doesn't yet take pipeline uploads from jobs, so every job's `scheduled_at` is its build's creation time; Buildkite gives an uploaded job its upload job's.
- Concurrency gates, which need `wait` steps, can't be submitted until submission takes dependent steps.
- In an `ordered` group, a job counts every job queued ahead of it, ready or not, as Buildkite's rule does. So once submission takes dependent steps, a step that depends on a later-uploaded step of its own group, at a limit that leaves no room for both, waits for good: the earlier job can't become ready and the later can't pass it.

## Trigger steps

A trigger step creates a build of the pipeline its `trigger` names, as Buildkite's [Trigger step](https://buildkite.com/docs/pipelines/configure/step_types/trigger_step) describes. Its job runs no agent and takes no capacity: once its dependencies are met it moves to `triggering`, and the reactor creates the child build in one transaction with the job's next state (`docs/state-machines.md`, Job). A redelivered stream record finds the job past `triggering` and creates no second child (R20).

- The child runs its pipeline's own steps, as a submission without YAML does, with `build.message`, `build.commit`, `build.branch`, `build.env` and `build.meta_data` applied. The message defaults to the step's label, the commit to `HEAD` and the branch to the target pipeline's default branch.
- The child's environment carries `BUILDKITE_TRIGGERED_FROM_BUILD_ID`, `BUILDKITE_TRIGGERED_FROM_BUILD_NUMBER` and `BUILDKITE_TRIGGERED_FROM_BUILD_PIPELINE_SLUG`, and its source is `trigger_job`.
- A synchronous step's job waits in `triggered` and finishes with exit status 0 when the child passes and 1 when it ends any other way, so its dependents follow the usual dependency rules. An asynchronous step's job finishes with exit status 0 as soon as the child exists, and the child's outcome never changes it.
- Canceling a synchronous step's job, or its build, cancels the child build. An asynchronous step's child is left running.
- The target is resolved when the step runs, not at upload: a pipeline that doesn't exist, whose steps submission doesn't take, or whose build the store refuses, such as one whose step graph is too large to store, finishes the step's job with exit status 1 and the reason recorded on the job as `trigger_error`.

These differ from Buildkite:

- A chain of triggered builds stops at the operator's trigger depth limit, `THRESH_TRIGGER_DEPTH_LIMIT` on the reactor, 10 by default: a trigger step in a build that many triggers deep fails with a reason naming the limit. Buildkite documents no such limit.
- The child is a submitted build, so it takes what submission takes (`internal/domain/build` `Submitter`): its pipeline's steps must be command, block, input, trigger and wait steps that always run, one job each. A target pipeline whose steps use `depends_on`, `if`, `branches`, `skip`, `matrix`, `parallelism` or groups fails the trigger step with the reason submission gives, recorded in the job's `trigger_error`; a target whose steps are a `pipeline upload`, which is what a pipeline without steps runs, takes all of these from the upload.
- A trigger step's job shows the child it created as `triggered_build_id`, or why it created none as `trigger_error`, on the native API's Job.
- A step without a label gives its child the parent build's message.
- `concurrency` is refused on a trigger step, whose job runs no agent to hold a slot; Buildkite lists no concurrency attributes for trigger steps.
- `soft_fail` and `retry` behave as on any step: a retried trigger step's job creates a new child build. Buildkite's per-trigger permission checks don't apply, since every pipeline of a deployment belongs to its one organization.
