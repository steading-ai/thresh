variable "defs" {
  description = "contrib/terraform/defs.json, decoded."
  type        = any
}

variable "name" {
  description = "Replaces the leading \"thresh\" of every name in defs, and prefixes each function's name."
  type        = string
}

variable "tags" {
  description = "Tags on every resource that takes them."
  type        = map(string)
}

variable "package_dir" {
  description = "The directory holding each function's package, <function>.zip, as mise run package builds them."
  type        = string
}

variable "log_retention_days" {
  description = "How long each function's log group keeps its events."
  type        = number
}

variable "reserved_concurrency" {
  description = "Concurrent executions reserved for a function, by function name; a function left out draws on the account's unreserved pool."
  type        = map(number)
  default     = {}
}

variable "policies" {
  description = "Each function's execution-role policy document, as JSON, by function name."
  type        = map(string)
}

variable "environment" {
  description = "Each function's environment variables, by function name."
  type        = map(map(string))
}

variable "table" {
  description = "The table's name, ARN and stream ARN, from the data module."
  type        = object({ name = string, arn = string, stream_arn = string })
}

variable "queues" {
  description = "Each queue's name, URL and ARN by its name in defs, from the data module."
  type        = map(object({ name = string, url = string, arn = string }))
}
