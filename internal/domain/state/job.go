package state

// JobState is a job attempt's state. Only canceling, canceled, timing_out
// and timed_out reach the agent, through job.state
// (docs/specs/007-job-execution-lifecycle.md "Job state response"); the
// rest are internal, named after Buildkite's where one fits.
type JobState string

// The job states (docs/adr/0002-execution-model.md "Job states").
const (
	JobPending      JobState = "pending"
	JobWaiting      JobState = "waiting"
	JobBlocked      JobState = "blocked"
	JobUnblocked    JobState = "unblocked"
	JobLimiting     JobState = "limiting"
	JobLimited      JobState = "limited"
	JobRunnable     JobState = "runnable"
	JobProvisioning JobState = "provisioning"
	JobAcquired     JobState = "acquired"
	JobRunning      JobState = "running"
	JobFinished     JobState = "finished"
	JobCanceling    JobState = "canceling"
	JobCanceled     JobState = "canceled"
	JobTimingOut    JobState = "timing_out"
	JobTimedOut     JobState = "timed_out"
	JobLost         JobState = "lost"
	JobExpired      JobState = "expired"
	JobSkipped      JobState = "skipped"
	JobBroken       JobState = "broken"
	// A trigger step's job creates its child build while triggering, and a
	// synchronous one stays triggered until the child ends.
	JobTriggering JobState = "triggering"
	JobTriggered  JobState = "triggered"
)

// JobEvent is something that happens to a job. The agent sends acquire,
// start and finish; the control plane decides the rest.
type JobEvent string

// The job events.
const (
	// The pipeline found unmet dependencies.
	JobWait JobEvent = "wait"
	// The pipeline found the dependencies met and no concurrency group.
	JobDependenciesMet JobEvent = "dependencies_met"
	// The pipeline found a dependency failed.
	JobDependencyFailed JobEvent = "dependency_failed"
	// A job a failed dependency skipped is decided again, since a job of
	// its build was retried by hand. Buildkite leaves such a job
	// waiting_failed, not finished (pipelines/configure/defining_steps.md
	// "Job states"), so a retry that passes lets it run.
	JobReopen JobEvent = "reopen"
	// The step is a block step.
	JobBlock   JobEvent = "block"
	JobUnblock JobEvent = "unblock"
	// The step is invalid.
	JobInvalid JobEvent = "invalid"
	// The step is a trigger step whose dependencies are met.
	JobTrigger JobEvent = "trigger"
	// A trigger step's child build was created: a synchronous step waits
	// for it, and an asynchronous one passes.
	JobChildCreated      JobEvent = "child_created"
	JobChildCreatedAsync JobEvent = "child_created_async"
	// A trigger step's child build couldn't be created: its pipeline
	// doesn't exist or won't build, or the trigger depth limit is reached.
	JobTriggerFailed JobEvent = "trigger_failed"
	// A synchronous trigger step's child build ended.
	JobChildEnded JobEvent = "child_ended"
	// The dependencies are met and the step has a concurrency group, so it
	// needs a slot (R15).
	JobLimit           JobEvent = "limit"
	JobSlotUnavailable JobEvent = "slot_unavailable"
	JobSlotAcquired    JobEvent = "slot_acquired"
	JobCancel          JobEvent = "cancel"
	// The job expiry deadline fired.
	JobExpire JobEvent = "expire"
	// The scheduler reserved capacity and requested an environment.
	JobReserve JobEvent = "reserve"
	// The job's environment ended before acquire, and the job may try
	// again without spending an attempt. The reactor counts these
	// environments and sends JobGiveUp at the third.
	JobRequeue JobEvent = "requeue"
	JobGiveUp  JobEvent = "give_up"
	// The runnable job's queue no longer exists: it waits, unplaced, for
	// a queue its agents rules match (internal/domain/targeting).
	JobUnplace JobEvent = "unplace"
	// The agent's job.acquire, job.start and job.finish, once accepted.
	JobAcquire JobEvent = "acquire"
	JobStart   JobEvent = "start"
	JobFinish  JobEvent = "finish"
	// The edge refused a canceling job's job.start, after which the agent
	// abandons the job without finishing it
	// (docs/specs/007-job-execution-lifecycle.md "Failure consequence").
	JobStartRefused JobEvent = "start_refused"
	// The job timeout deadline fired.
	JobTimeout JobEvent = "timeout"
	// The termination grace deadline fired.
	JobTerminationGrace JobEvent = "termination_grace"
	// The accepted-not-started deadline fired.
	JobAcceptedNotStarted JobEvent = "accepted_not_started"
	// The heartbeat-loss deadline fired.
	JobHeartbeatLoss JobEvent = "heartbeat_loss"
	// The job's agent pinged, which in acquire-job mode means the job is
	// over for it (docs/adr/0002-execution-model.md).
	JobPing JobEvent = "ping"
	// The job's environment reported that the agent exited, that it was
	// terminated, or that the backend lost it.
	JobEnvExited     JobEvent = "exited"
	JobEnvTerminated JobEvent = "terminated"
	JobEnvLost       JobEvent = "lost"
)

var (
	jobDisarm = []Effect{
		DisarmTimer{AcceptedNotStartedTimer},
		DisarmTimer{TerminationGraceTimer},
		DisarmTimer{JobTimeoutTimer},
		DisarmTimer{JobExpiryTimer},
	}
	// Every terminal state ends the environment and the job token (R1,
	// R24).
	jobEnded = effects([]Effect{TerminateEnv{}, RevokeJobToken{}, ReleaseConcurrency{}, NotifyBuild{}}, jobDisarm)
	// An attempt that ran, or could have, may be retried.
	jobEndedRetry     = effects(jobEnded, []Effect{ArmRetryEvaluation{}})
	jobBecameRunnable = []Effect{ArmTimer{Kind: JobExpiryTimer}}
	jobStopping       = []Effect{ArmTimer{Kind: TerminationGraceTimer}}
)

// Job is the job attempt state machine.
var Job = newMachine("job",
	[]JobState{
		JobPending, JobWaiting, JobBlocked, JobUnblocked, JobLimiting, JobLimited, JobRunnable,
		JobProvisioning, JobAcquired, JobRunning, JobFinished, JobCanceling, JobCanceled,
		JobTimingOut, JobTimedOut, JobLost, JobExpired, JobSkipped, JobBroken, JobTriggering, JobTriggered,
	},
	[]JobEvent{
		JobWait, JobDependenciesMet, JobDependencyFailed, JobReopen, JobBlock, JobUnblock, JobInvalid,
		JobTrigger, JobChildCreated, JobChildCreatedAsync, JobTriggerFailed, JobChildEnded,
		JobLimit, JobSlotUnavailable, JobSlotAcquired, JobCancel, JobExpire, JobReserve,
		JobRequeue, JobGiveUp, JobUnplace, JobAcquire, JobStart, JobStartRefused, JobFinish, JobTimeout, JobTerminationGrace,
		JobAcceptedNotStarted, JobHeartbeatLoss, JobPing, JobEnvExited, JobEnvTerminated, JobEnvLost,
	},
	JobPending, nil,
	[]JobState{JobUnblocked, JobFinished, JobCanceled, JobTimedOut, JobLost, JobExpired, JobSkipped, JobBroken},
	[]rule[JobState, JobEvent]{
		{From: []JobState{JobPending}, On: JobWait, To: JobWaiting},
		{From: []JobState{JobPending, JobWaiting}, On: JobDependenciesMet, To: JobRunnable, Effects: jobBecameRunnable},
		{From: []JobState{JobPending, JobWaiting}, On: JobLimit, To: JobLimiting},
		{From: []JobState{JobLimiting}, On: JobSlotUnavailable, To: JobLimited},
		{From: []JobState{JobLimiting, JobLimited}, On: JobSlotAcquired, To: JobRunnable, Effects: jobBecameRunnable},
		{From: []JobState{JobPending, JobWaiting}, On: JobBlock, To: JobBlocked},
		{From: []JobState{JobBlocked}, On: JobUnblock, To: JobUnblocked, Effects: jobEnded},
		{From: []JobState{JobPending}, On: JobInvalid, To: JobBroken, Effects: jobEnded},
		// A trigger step runs no agent job and takes no capacity: the
		// reactor creates its child build, and the child's end resolves a
		// synchronous one, which finishes with exit status 0 or 1.
		{From: []JobState{JobPending, JobWaiting}, On: JobTrigger, To: JobTriggering},
		{From: []JobState{JobTriggering}, On: JobChildCreated, To: JobTriggered},
		{From: []JobState{JobTriggering}, On: JobChildCreatedAsync, To: JobFinished, Effects: jobEnded},
		{From: []JobState{JobTriggering}, On: JobTriggerFailed, To: JobFinished, Effects: jobEnded},
		{From: []JobState{JobTriggered}, On: JobChildEnded, To: JobFinished, Effects: jobEnded},
		{From: []JobState{JobPending, JobWaiting}, On: JobDependencyFailed, To: JobSkipped, Effects: jobEnded},
		{From: []JobState{JobSkipped}, On: JobReopen, To: JobPending, Reopens: true},
		{From: []JobState{JobPending, JobWaiting, JobBlocked, JobLimiting, JobLimited, JobRunnable, JobProvisioning, JobTriggering, JobTriggered}, On: JobCancel, To: JobCanceled, Effects: jobEnded},
		{From: []JobState{JobAcquired, JobRunning}, On: JobCancel, To: JobCanceling, Effects: jobStopping},
		// Expiry is armed on becoming runnable, so only a runnable job
		// expires.
		{From: []JobState{JobRunnable}, On: JobExpire, To: JobExpired, Effects: jobEnded},
		{From: []JobState{JobRunnable}, On: JobReserve, To: JobProvisioning},
		{From: []JobState{JobRunnable}, On: JobUnplace, To: JobWaiting, Effects: []Effect{DisarmTimer{JobExpiryTimer}}},
		// Requeueing arms the expiry again at its first due time, counted
		// from the job's creation: a timer that fired while the job was
		// provisioning is spent.
		{From: []JobState{JobProvisioning}, On: JobRequeue, To: JobRunnable, Effects: jobBecameRunnable},
		{From: []JobState{JobProvisioning}, On: JobGiveUp, To: JobLost, Effects: jobEndedRetry},
		{From: []JobState{JobProvisioning}, On: JobAcquire, To: JobAcquired, Effects: []Effect{
			DisarmTimer{JobExpiryTimer}, DisarmTimer{AcquireWindowTimer}, ArmTimer{Kind: AcceptedNotStartedTimer},
		}},
		{From: []JobState{JobAcquired}, On: JobStart, To: JobRunning, Effects: []Effect{
			DisarmTimer{AcceptedNotStartedTimer}, ArmTimer{Kind: JobTimeoutTimer},
		}},
		{From: []JobState{JobRunning}, On: JobFinish, To: JobFinished, Effects: jobEndedRetry},
		{From: []JobState{JobCanceling}, On: JobFinish, To: JobCanceled, Effects: jobEnded},
		{From: []JobState{JobCanceling}, On: JobStartRefused, To: JobCanceled, Effects: jobEnded},
		{From: []JobState{JobTimingOut}, On: JobFinish, To: JobTimedOut, Effects: jobEndedRetry},
		{From: []JobState{JobRunning}, On: JobTimeout, To: JobTimingOut, Effects: jobStopping},
		{From: []JobState{JobCanceling}, On: JobTerminationGrace, To: JobCanceled, Effects: jobEnded},
		{From: []JobState{JobTimingOut}, On: JobTerminationGrace, To: JobTimedOut, Effects: jobEndedRetry},
		{From: []JobState{JobAcquired}, On: JobAcceptedNotStarted, To: JobLost, Effects: jobEndedRetry},
		{From: []JobState{JobAcquired, JobRunning}, On: JobHeartbeatLoss, To: JobLost, Effects: jobEndedRetry},
		{From: []JobState{JobAcquired, JobRunning}, On: JobPing, To: JobLost, Effects: jobEndedRetry},
		{From: []JobState{JobCanceling}, On: JobPing, To: JobCanceled, Effects: jobEnded},
		{From: []JobState{JobTimingOut}, On: JobPing, To: JobTimedOut, Effects: jobEndedRetry},
		// The lost rule (R2): the environment ending before an accepted
		// finish loses the job. A canceling or timing-out job is left to
		// its termination grace.
		{From: []JobState{JobAcquired, JobRunning}, On: JobEnvExited, To: JobLost, Effects: jobEndedRetry},
		{From: []JobState{JobAcquired, JobRunning}, On: JobEnvTerminated, To: JobLost, Effects: jobEndedRetry},
		{From: []JobState{JobAcquired, JobRunning}, On: JobEnvLost, To: JobLost, Effects: jobEndedRetry},
	},
)
