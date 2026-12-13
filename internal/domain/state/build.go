package state

// BuildState is a build's state, as Buildkite names them.
type BuildState string

// The build states.
const (
	BuildCreating  BuildState = "creating"
	BuildScheduled BuildState = "scheduled"
	BuildRunning   BuildState = "running"
	BuildPassed    BuildState = "passed"
	BuildFailing   BuildState = "failing"
	BuildFailed    BuildState = "failed"
	BuildBlocked   BuildState = "blocked"
	BuildCanceling BuildState = "canceling"
	BuildCanceled  BuildState = "canceled"
	BuildSkipped   BuildState = "skipped"
	BuildNotRun    BuildState = "not_run"
)

// BuildEvent is something that happens to a build. The pipeline package
// derives most of them from its jobs' states.
type BuildEvent string

// The build events.
const (
	// The build's pipeline was read and its first steps created.
	BuildSchedule BuildEvent = "schedule"
	// The pipeline could not be read or uploaded.
	BuildPipelineFailed BuildEvent = "pipeline_failed"
	// The build was decided not to run, before any step.
	BuildNotRunEvent BuildEvent = "not_run"
	// A newer build superseded this one before it started.
	BuildSkip BuildEvent = "skip"
	// A job of the build started.
	BuildStart BuildEvent = "start"
	// A job failed while others are still unfinished.
	BuildJobFailed BuildEvent = "job_failed"
	// A failing build's jobs no longer show a failure: a retry replaced
	// each job that failed.
	BuildRecovered BuildEvent = "recovered"
	// Every runnable job is done and a block step waits.
	BuildBlock   BuildEvent = "block"
	BuildUnblock BuildEvent = "unblock"
	// Every job is done.
	BuildAllPassed   BuildEvent = "all_passed"
	BuildAllDone     BuildEvent = "all_done_with_failures"
	BuildCancel      BuildEvent = "cancel"
	BuildJobsSettled BuildEvent = "jobs_settled"
	// The build lifetime deadline fired.
	BuildLifetime BuildEvent = "lifetime"
	// A job of the ended build was retried by hand, so the build runs
	// again until its jobs decide it anew
	// (pipelines/configure/defining_steps.md "Build timestamps").
	BuildReopen BuildEvent = "reopen"
)

var (
	buildEnded     = []Effect{PublishBuildFinished{}, DisarmTimer{BuildLifetimeTimer}}
	buildCanceling = []Effect{CancelJobs{}}
	buildActive    = []BuildState{BuildScheduled, BuildRunning, BuildFailing, BuildBlocked}
)

// Build is the build state machine.
var Build = newMachine("build",
	[]BuildState{
		BuildCreating, BuildScheduled, BuildRunning, BuildPassed, BuildFailing, BuildFailed,
		BuildBlocked, BuildCanceling, BuildCanceled, BuildSkipped, BuildNotRun,
	},
	[]BuildEvent{
		BuildSchedule, BuildPipelineFailed, BuildNotRunEvent, BuildSkip, BuildStart, BuildJobFailed, BuildRecovered,
		BuildBlock, BuildUnblock, BuildAllPassed, BuildAllDone, BuildCancel, BuildJobsSettled, BuildLifetime, BuildReopen,
	},
	BuildCreating, []Effect{ArmTimer{Kind: BuildLifetimeTimer}},
	[]BuildState{BuildPassed, BuildFailed, BuildCanceled, BuildSkipped, BuildNotRun},
	[]rule[BuildState, BuildEvent]{
		{From: []BuildState{BuildCreating}, On: BuildSchedule, To: BuildScheduled},
		{From: []BuildState{BuildCreating}, On: BuildPipelineFailed, To: BuildFailed, Effects: buildEnded},
		{From: []BuildState{BuildCreating}, On: BuildNotRunEvent, To: BuildNotRun, Effects: buildEnded},
		{From: []BuildState{BuildScheduled}, On: BuildSkip, To: BuildSkipped, Effects: effects(buildCanceling, buildEnded)},
		{From: []BuildState{BuildScheduled}, On: BuildStart, To: BuildRunning},
		// A job can fail or end without ever starting (broken, expired,
		// canceled), so failure is accepted before the build runs too.
		{From: []BuildState{BuildScheduled, BuildRunning}, On: BuildJobFailed, To: BuildFailing},
		{From: []BuildState{BuildFailing}, On: BuildRecovered, To: BuildRunning},
		{From: []BuildState{BuildScheduled, BuildRunning}, On: BuildBlock, To: BuildBlocked},
		{From: []BuildState{BuildBlocked}, On: BuildUnblock, To: BuildRunning},
		{From: []BuildState{BuildScheduled, BuildRunning}, On: BuildAllPassed, To: BuildPassed, Effects: buildEnded},
		{From: []BuildState{BuildScheduled, BuildRunning, BuildFailing, BuildBlocked}, On: BuildAllDone, To: BuildFailed, Effects: buildEnded},
		{From: []BuildState{BuildCreating}, On: BuildCancel, To: BuildCanceled, Effects: buildEnded},
		{From: buildActive, On: BuildCancel, To: BuildCanceling, Effects: buildCanceling},
		{From: []BuildState{BuildCanceling}, On: BuildJobsSettled, To: BuildCanceled, Effects: buildEnded},
		{From: buildActive, On: BuildLifetime, To: BuildCanceling, Effects: buildCanceling},
		// Buildkite refuses a retry in a canceled build
		// (apis/rest_api/jobs.md "Retry a job"), and a skipped or not_run
		// build has no job to retry. Its lifetime still counts from its
		// creation (pipelines/configure/maximum_build_lifetime.md).
		{From: []BuildState{BuildPassed, BuildFailed}, On: BuildReopen, To: BuildRunning, Effects: []Effect{ArmTimer{Kind: BuildLifetimeTimer}}, Reopens: true},
	},
)
