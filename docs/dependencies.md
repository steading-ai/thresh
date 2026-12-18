# Step dependencies and build state

`internal/pipeline/dag` decides which of a build's jobs may run, which wait, which a failed dependency stops, and what state the build is in. It follows Buildkite's documentation, `pages/pipelines/configure` in buildkite/docs: `depends_on.md`, `step_types/wait_step.md`, `step_types/block_step.md`, `step_types/input_step.md`, `step_types/group_step.md`, `soft_fail.md`, and `step_types/command_step.md` for `cancel_on_build_failing`. This page states the rules as Thresh implements them, and the choices Thresh makes where those pages say nothing or Thresh's states differ.

## The graph

`pipeline.Graph` builds a build's graph once, when the pipeline is created or uploaded, from the validated model. A step whose `if` or `branches` excludes it makes no node, and neither does a step whose `skip` attribute is set, nor a group whose steps are all excluded. A dependency on such a step is ignored, as Buildkite treats a skipped step as satisfied.

Each step depends on:

- the steps its `depends_on` names, when it sets `depends_on`, even to nothing;
- otherwise, the nearest preceding `wait` or `block` step in its list.

A `wait` or `block` step depends on every step since the previous one, and on that one, so it waits for every step above it. An `input` step depends only on what it names, and no step depends on it implicitly. `step_types/_block_wait.md` says a wait step next to a block step is ignored. A wait directly before a block loses its `continue_on_failure`, so the block still never follows a failure. A wait directly after a block depends only on the block, which is the same as being ignored.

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

An edge allows failure when the dependency sets `allow_failure`, or when the step sets `allow_dependency_failure`. A `wait` step with `continue_on_failure` also passes a step that failed or that a failure kept from running. It doesn't pass a canceled step, nor a wait or block step a failure stopped, so a failure before a regular wait stops everything after it.

A step whose dependencies are all satisfied becomes runnable, or blocked if it is a `block` or `input` step. A step with an unsatisfied dependency is stopped. A step with a dependency still unfinished waits.

The reactor evaluates the whole graph after each job ends or starts running, while the build is scheduled, running, failing or blocked. One evaluation stops every step downstream of a failure. The evaluation is a function of the jobs' states alone, so evaluating the same states again decides the same things (R20), and it decides only events the job machine accepts in the jobs' current states.

## Build state

After the decisions are carried out:

- a `scheduled` build becomes `running` once one of its jobs has started running, as Buildkite's build starts with its first job; a build that is `running` can be superseded only by `cancel_running_branch_builds`, not `skip_queued_branch_builds`;
- a build with active jobs stays `scheduled` or `running`, and becomes `failing` once a job fails;
- a build with no active job and a blocked one is `blocked`, unless a job failed, which makes it `failed`. Its `blocked_state` is the most severe of the blocked steps': `failed`, then `running`, then `passed`;
- a build whose jobs have all ended is `passed`, or `failed` if any job failed, was broken, didn't run or was canceled. A failure that a dependent allows still fails the build;
- a build with no jobs doesn't run.

Once the build is failing, the unfinished jobs of every step that sets `cancel_on_build_failing` are canceled, in the same evaluation that sees the failure.

## Uploads

A job adds steps to its build with `buildkite-agent pipeline upload` (`docs/specs/010-pipeline-uploads.md`). The edge stores each upload as `pending`, and the reactor applies it or rejects it (`internal/domain/build`, `Uploads.Apply`). It writes the new steps' and jobs' items first, named by their place in the upload so a retry writes the same ones, then the graph and the upload's state in one write that the graph's version conditions: until that write lands, no evaluation reads the new jobs. Applying it validates the pipeline against the build, decides each step's `if` and `branches` against the build (`docs/conditionals.md`), expands matrix and parallel steps, and inserts the steps that remain (`dag.Insert`):

- **After the uploading step.** The uploaded steps go directly after the uploading job's top-level step, or its group when it is in one, and before the steps after it, as `pipelines/configure/dynamic_pipelines.md` places them. Each upload goes after the steps of the uploading step's earlier uploads, so one job's uploads keep the order the agent sends them in.
- **Implicit dependencies follow the position.** Uploaded steps before the upload's first wait or block step depend on the wait or block step before the uploading step. An uploaded wait or block step depends on every step since that one, the uploading step included. The next wait or block step after the uploading step also waits for the uploaded steps. A step between the uploading step and that wait keeps its dependencies: it was released with the uploading step.
- **Keys are the build's.** An uploaded step may depend on any step of the build by key, and may not take a key a step of the build has.
- **`replace` removes the steps that haven't started.** Each top-level step after the uploading step whose jobs are all pending, waiting or blocked, each wait step there, and each group there whose steps are all such, is marked removed. A removed step leaves the build while none of its jobs has started (`dag.Graph.Dropped`): it has no decision, doesn't count towards the build's state, counts as passed for any step that depends on it, has its jobs canceled by the next evaluation, and is left out of the native API's build graph. A removed step whose job started before the upload landed stays in the build and runs as it would have; if that job is then canceled, the step leaves the build as an unstarted one would, since a canceled job doesn't record whether it started.
- **Limits.** An upload makes at most 500 jobs, and a build at most 4,000 (`pipeline.MaxUploadJobs`, `pipeline.MaxBuildJobs`), counting the jobs of every step not removed. A removed step's job items stay in the table, so a build that replaces steps again and again may hold more than 4,000.

A rejected upload changes nothing: the items an earlier attempt to apply it wrote are removed. Its status carries the reason: the problems validation found with their paths in the uploaded pipeline, a cycle naming the keys of the steps in it, or a limit with the number it breaks.

## Where Thresh differs from Buildkite

- **A stopped step's job is `skipped`.** Buildkite leaves a step a failed dependency stops in `waiting_failed`. Thresh has no such state; `docs/adr/0002-execution-model.md` sends the job through `dependency_failed` to `skipped`. A retry by hand of any job of the build reopens it to `pending`, so it runs once the retry passes, as a `waiting_failed` job does. Dependents still count it as not run, so `allow_failure` lets them run, as `depends_on.md` describes for `waiting_failed`.
- **Blocked jobs of a failed build are canceled.** Buildkite moves them to `blocked_failed`. A build fails with a job still blocked only when a block step started beside the step that failed, rather than after it. When the build ends, Thresh cancels such a job, and every job still waiting behind it, in the same transaction, so no job of an ended build stays unfinished (`internal/domain/build`, `Decide`). The unblock use case refuses any job whose build has ended. A retry by hand that reopens the build leaves such a job canceled, so the build fails again unless it too is retried.
- **An expired dependency counts as failed.** `depends_on.md` lists canceled and expired together as not satisfied, and says only of a canceled job that `allow_dependency_failure` doesn't run its dependents. Thresh lets `allow_dependency_failure` cover an expired dependency.
- **A canceled job fails the build.** The pages don't say what one canceled job does to a build that isn't itself canceled.
- **`continue_on_failure` and steps that didn't run.** `wait_step.md` shows a regular wait after a failure stopping a later `continue_on_failure` wait, and says nothing of a step that a failed `depends_on` kept from running. Thresh passes such a step, as it would the failure behind it, and stops only at a stopped wait or block step. A step that didn't run doesn't record why, so a `continue_on_failure` wait whose `depends_on` names only a step a cancellation kept from running passes it, though Buildkite doesn't continue after a cancellation; without `depends_on`, the wait also depends on the canceled step and stops.
- **A field's `format` is RE2.** Buildkite follows the HTML `pattern` attribute, whose syntax is JavaScript's. Thresh anchors the format at both ends and refuses, at upload, one RE2 can't compile.
- **A step with `skip` makes no job.** Buildkite shows it as a broken job with the skip reason. The pages say a step skipped by `if` satisfies its dependents; Thresh reads `skip` the same way.
