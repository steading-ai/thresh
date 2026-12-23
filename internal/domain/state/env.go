package state

// EnvState is an execution environment's state. It names no backend
// detail.
type EnvState string

// The environment states (docs/adr/0002-execution-model.md "Environment
// states").
const (
	EnvRequested    EnvState = "requested"
	EnvProvisioning EnvState = "provisioning"
	EnvBooting      EnvState = "booting"
	EnvBound        EnvState = "bound"
	EnvDraining     EnvState = "draining"
	EnvTerminated   EnvState = "terminated"
	EnvFailed       EnvState = "failed"
)

// EnvEvent is something that happens to an environment: a backend
// lifecycle event, an edge observation, a deadline, or its job ending.
type EnvEvent string

// The environment events.
const (
	// The backend accepted Provision.
	EnvProvisionAccepted EnvEvent = "provision_accepted"
	// The scheduler's capacity retries ran out.
	EnvCapacityExhausted EnvEvent = "capacity_exhausted"
	// Backend lifecycle events.
	EnvLaunched    EnvEvent = "launched"
	EnvRunning     EnvEvent = "running"
	EnvExited      EnvEvent = "exited"
	EnvLost        EnvEvent = "lost"
	EnvInterrupted EnvEvent = "interrupted"
	EnvFailedEvent EnvEvent = "failed"
	// The agent registered with the environment's acquisition token.
	EnvRegistered EnvEvent = "registered"
	// The agent pinged, which in acquire-job mode means its job is over.
	EnvPing EnvEvent = "ping"
	// The environment's job reached a terminal state.
	EnvJobEnded EnvEvent = "job_ended"
	// Its agent, or its job through `buildkite-agent stop`, asked it to
	// stop (agent.stop).
	EnvStopRequested EnvEvent = "stop_requested"
	// Deadlines.
	EnvAcquireWindow EnvEvent = "acquire_window"
	EnvHeartbeatLoss EnvEvent = "heartbeat_loss"
	EnvLifetime      EnvEvent = "lifetime"
	EnvTeardownGrace EnvEvent = "teardown_grace"
	// The backend confirmed Terminate.
	EnvTerminateConfirmed EnvEvent = "terminate_confirmed"
)

var (
	envLive  = []EnvState{EnvRequested, EnvProvisioning, EnvBooting, EnvBound}
	envGone  = []Effect{ReleaseCapacity{}, RevokeAgentToken{}, DisarmTimer{AcquireWindowTimer}, DisarmTimer{HeartbeatLossTimer}, DisarmTimer{TeardownGraceTimer}, DisarmTimer{EnvLifetimeTimer}, DisarmTimer{LaunchRetryTimer}}
	envDrain = []Effect{ArmTimer{Kind: TeardownGraceTimer}, DisarmTimer{AcquireWindowTimer}, DisarmTimer{HeartbeatLossTimer}, DisarmTimer{LaunchRetryTimer}}
	// Leaving requested ends a launch retry the backend's refusal armed;
	// no machine move arms one (docs/adr/0005-capacity-and-scheduling.md,
	// check 4).
	envLaunched = []Effect{DisarmTimer{LaunchRetryTimer}}
	// Entering failed calls Terminate at once, to reclaim anything
	// half-created.
	envFail = effects([]Effect{CallTerminate{}}, envGone)
)

// Env is the execution environment state machine.
var Env = newMachine("environment",
	[]EnvState{EnvRequested, EnvProvisioning, EnvBooting, EnvBound, EnvDraining, EnvTerminated, EnvFailed},
	[]EnvEvent{
		EnvProvisionAccepted, EnvCapacityExhausted, EnvLaunched, EnvRunning, EnvExited, EnvLost,
		EnvInterrupted, EnvFailedEvent, EnvRegistered, EnvPing, EnvJobEnded, EnvStopRequested, EnvAcquireWindow,
		EnvHeartbeatLoss, EnvLifetime, EnvTeardownGrace, EnvTerminateConfirmed,
	},
	EnvRequested, []Effect{ArmTimer{Kind: AcquireWindowTimer}, ArmTimer{Kind: EnvLifetimeTimer}},
	[]EnvState{EnvTerminated, EnvFailed},
	[]rule[EnvState, EnvEvent]{
		{From: []EnvState{EnvRequested}, On: EnvProvisionAccepted, To: EnvProvisioning, Effects: envLaunched},
		{From: []EnvState{EnvRequested}, On: EnvCapacityExhausted, To: EnvFailed, Effects: envFail},
		// Running can overtake launched; either means the backend started it.
		{From: []EnvState{EnvProvisioning}, On: EnvLaunched, To: EnvBooting},
		{From: []EnvState{EnvProvisioning}, On: EnvRunning, To: EnvBooting},
		{From: []EnvState{EnvProvisioning, EnvBooting}, On: EnvFailedEvent, To: EnvFailed, Effects: envFail},
		// An agent can register before its backend's launched event
		// arrives, and before the provisioner records that Provision was
		// accepted: Provision has been called once the environment's
		// acquisition token is published. The late acceptance then
		// records the backend's ref and changes nothing else.
		{From: []EnvState{EnvRequested}, On: EnvRegistered, To: EnvBound, Effects: effects([]Effect{ArmTimer{Kind: HeartbeatLossTimer}}, envLaunched)},
		{From: []EnvState{EnvProvisioning, EnvBooting}, On: EnvRegistered, To: EnvBound, Effects: []Effect{ArmTimer{Kind: HeartbeatLossTimer}}},
		{From: []EnvState{EnvBound}, On: EnvProvisionAccepted, To: ""},
		{From: []EnvState{EnvProvisioning, EnvBooting, EnvBound}, On: EnvExited, To: EnvDraining, Effects: envDrain},
		{From: []EnvState{EnvProvisioning, EnvBooting, EnvBound}, On: EnvLost, To: EnvDraining, Effects: envDrain},
		// An interruption is recorded and changes nothing else.
		{From: []EnvState{EnvProvisioning, EnvBooting, EnvBound, EnvDraining}, On: EnvInterrupted, To: "", Effects: []Effect{RecordInterruption{}}},
		{From: envLive, On: EnvJobEnded, To: EnvDraining, Effects: envDrain},
		{From: envLive, On: EnvStopRequested, To: EnvDraining, Effects: envDrain},
		{From: envLive, On: EnvAcquireWindow, To: EnvDraining, Effects: envDrain},
		{From: envLive, On: EnvLifetime, To: EnvDraining, Effects: envDrain},
		{From: []EnvState{EnvBound}, On: EnvPing, To: EnvDraining, Effects: envDrain},
		{From: []EnvState{EnvBound}, On: EnvHeartbeatLoss, To: EnvDraining, Effects: envDrain},
		{From: []EnvState{EnvDraining}, On: EnvTeardownGrace, To: EnvDraining, Effects: []Effect{CallTerminate{}}},
		{From: []EnvState{EnvDraining}, On: EnvTerminateConfirmed, To: EnvTerminated, Effects: envGone},
	},
)
