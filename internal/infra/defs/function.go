package defs

import (
	"time"

	"github.com/steading-ai/thresh/internal/infra/defs/routes"
)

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
	// depends on it, and zero where nothing does, which deploys
	// DefaultFunctionTimeout.
	Timeout int
	// Memory is the function's memory in MB (docs/capacity.md, "Running
	// cost").
	Memory int
}

// DefaultFunctionTimeout is the timeout, in seconds, of a function whose
// code depends on none: the default visibility timeout, which a queue that
// invokes it must be at least.
const DefaultFunctionTimeout = DefaultVisibilityTimeout

// APITimeout is the api function's timeout, in seconds: the longest a REST
// STREAM response runs, since the api serves them
// (docs/adr/0006-ingress-and-native-api.md).
const APITimeout = int(routes.StreamMax / time.Second)

// DeployedTimeout is f's timeout as deployed.
func (f Function) DeployedTimeout() int {
	if f.Timeout == 0 {
		return DefaultFunctionTimeout
	}
	return f.Timeout
}

// Functions lists every function. The replica counts are caps chosen for
// local runs, not AWS's concurrency: on AWS the reactor runs up to
// ParallelizationFactor 10 per stream shard, the scheduler one invocation
// per active FIFO message group, and the request-serving functions one per
// request in flight. Locally, work beyond the cap waits in the shim.
//
// Memory follows docs/capacity.md: the edge's 256 MB and the compactor's
// 512 MB are ADR 0008's, the api has the edge's as the other function
// serving HTTP, and the rest Lambda's default and lowest, 128 MB.
var Functions = []Function{
	{Name: "edge", LocalReplicas: 8, Timeout: EdgeTimeout, Memory: 256},
	{Name: "api", LocalReplicas: 2, Timeout: APITimeout, Memory: 256},
	{Name: "reactor", LocalReplicas: 10, Memory: 128},
	{Name: "scheduler", LocalReplicas: 4, Timeout: SchedulerTimeout, Memory: 128},
	{Name: "timers", LocalReplicas: 2, Memory: 128},
	{Name: "compactor", LocalReplicas: 1, Timeout: CompactorTimeout, Memory: 512},
}
