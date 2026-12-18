output "table" {
  description = "The table's name, ARN and stream ARN."
  value       = module.data.table
}

output "buckets" {
  description = "Each bucket's name and ARN, by its name in defs.json."
  value       = module.data.buckets
}

output "queues" {
  description = "Each queue's name, URL and ARN, by its name in defs.json."
  value       = module.data.queues
}

output "signing_key" {
  description = "The KMS signing key's ID, ARN and alias."
  value       = module.data.signing_key
}

output "request_hash_key" {
  description = "The KMS HMAC key's ID, ARN and alias, which the API derives its idempotency request-hash key from (docs/security.md, \"Secrets\")."
  value       = module.data.keys["thresh-request-hash"]
}

output "parameter_prefixes" {
  description = "The SSM Parameter Store paths under which Thresh keeps secrets and acquisition tokens."
  value       = module.data.parameter_prefixes
}

output "scheduler" {
  description = "The EventBridge Scheduler group, and the role its schedules assume to send to the timers queue."
  value       = module.data.scheduler
}

output "functions" {
  description = "Each function's name, ARN, role ARN and role name, by its name in defs.json."
  value       = module.functions.functions
}

output "endpoints" {
  description = "The agent's endpoint, the native API's base URL, and each mapping's base URL by mapping."
  value       = module.ingress.endpoints
}

output "environment_image" {
  description = "The EC2 environment image's pipeline ARN and pins, or null where environment_image is false."
  value       = try(module.environments[0].image, null)
}

output "environment_network" {
  description = "The EC2 environments' VPC, subnets and security group, or null where environment_network is false."
  value       = try(module.network[0].network, null)
}
