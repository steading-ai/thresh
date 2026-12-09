package defs

// Function describes one Lambda function.
type Function struct {
	// Name is the function's name and the cmd/ directory of its entry
	// point.
	Name string
	// LocalReplicas is how many containers run it in the Compose stack.
	// The Runtime Interface Emulator serves one invocation at a time
	// (docs/adr/0007-local-emulation.md), so this caps the invocations in
	// flight; a shim sends each replica, by its container name, at most
	// one at a time.
	LocalReplicas int
	// Timeout is the function's timeout in seconds where Thresh's code
	// depends on it, and zero where nothing does.
	Timeout int
}

// Functions lists every function. The replica counts are caps chosen for
// local runs, not AWS's concurrency: on AWS the reactor runs up to
// ParallelizationFactor 10 per stream shard, the scheduler one invocation
// per active FIFO message group, and the request-serving functions one per
// request in flight. Locally, work beyond the cap waits in the shim.
var Functions = []Function{
	{Name: "edge", LocalReplicas: 8, Timeout: EdgeTimeout},
	{Name: "api", LocalReplicas: 2},
	{Name: "reactor", LocalReplicas: 10},
	{Name: "scheduler", LocalReplicas: 4, Timeout: SchedulerTimeout},
	{Name: "timers", LocalReplicas: 2},
	{Name: "compactor", LocalReplicas: 1, Timeout: CompactorTimeout},
}
