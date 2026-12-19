package defs

// ScheduleGroup is the EventBridge Scheduler group the Compose stack
// keeps every schedule in: the stack's own, as a deployment's is its own,
// named after the deployment (contrib/terraform/modules/data). The timers
// shim serves it besides the default group.
const ScheduleGroup = "thresh"
