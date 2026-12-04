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
