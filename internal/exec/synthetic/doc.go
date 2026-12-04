// Package synthetic is the load-test execution backend (R36): each
// environment is a synthetic agent, a goroutine in the load driver
// (cmd/thresh-load) that speaks the real HTTP agent protocol to the edge
// through the same gateway, and runs no job process. Its job's command
// selects what it does (Select), so a pipeline chooses the behaviours a
// load test exercises.
//
// # Agent
//
// An Agent follows the acquire-job sequence of
// docs/specs/003-agent-lifecycle.md "Acquire-job mode": register with the
// acquisition token, connect, heartbeat, acquire honouring 423 and
// Retry-After, start, upload log chunks and poll job.state, finish, ping
// until the answer isn't pause, and disconnect. Each call retries as the
// retry matrix of docs/specs/014-error-handling-and-reliability.md says
// the real agent does, so the edge's replay paths see real traffic. It
// is written from docs/specs/, not from the agent's packages, so a
// divergence fails a spec instead of being shared.
//
// It simplifies the real agent in these ways, each against the section
// that describes what it leaves out:
//
//   - It uploads its log from one worker, in order, not three
//     (docs/specs/008-job-logs.md "Chunk pipeline"), and its log is
//     numbered lines (Log) at the behaviour's rate, not a process's
//     output (008 "Content of the log stream").
//   - It sends its first ping as soon as its job is finished, then one
//     each ping_interval while paused, rather than on the ping loop's
//     running ticks (docs/specs/004-dispatch-polling.md "Timing").
//   - On a cancel it stops at once and finishes with exit status -1 and
//     signal SIGTERM; there is no process to signal and wait on
//     (docs/specs/007-job-execution-lifecycle.md "Cancellation"). Every
//     job.state answer that stops the real agent stops it with signal
//     reason cancel.
//   - It registers with the acquire-job feature and none of the real
//     agent's others, an empty priority, and no pid or machine ID
//     (003 "Register request"), and it ignores a register answer's
//     request_headers (docs/specs/002-authentication-and-credentials.md).
//   - It doesn't stream pings, fetch secrets, upload artifacts or
//     pipelines, or export telemetry.
//   - A lost heartbeat stops it with exit status 1, without the real
//     agent's forced-stop sequence (014 "Heartbeat unrecoverable").
//
// # Backend and driver
//
// A Driver hosts the environments, and Backend, which the control plane
// runs, reaches it over HTTP, so the agents' load is in the driver's
// process. Provisioning starts an agent with the token the spec's
// bootstrap credential names, read through a Resolver as the environment
// would; terminating stops it. The driver enforces the rate-limit hint
// for every backend that reaches it.
//
// The control API, under the driver's URL, takes and answers the JSON
// encodings of the internal/exec types:
//
//	POST   /v1/environments       exec.EnvSpec → 200 exec.Handle; 429 {retryable, retry_after_ms, reason} over the limits; 400 for a spec it can't take
//	GET    /v1/environments/{id}  → 200 exec.Handle; 404 for an environment unknown or terminated
//	DELETE /v1/environments/{id}  → 204, for any environment
//	GET    /v1/events?limit=n     → 200 [exec.Event], once there is one or after Longest; each event is answered to one caller
//	GET    /healthz               → 204
//
// An event is delivered at most once: one lost on its way to a backend
// leaves the control plane to find the environment by Describe, as for
// any backend whose report never arrived.
package synthetic
