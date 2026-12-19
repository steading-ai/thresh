variable "name" {
  description = "Prefixes every resource's name, in place of defs.json's \"thresh\", so two deployments share an account without colliding. Bucket names are global, so it must make them unique across AWS."
  type        = string
  default     = "thresh"

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{0,30}[a-z0-9]$", var.name))
    error_message = "name is 2 to 32 lowercase letters, digits and hyphens, starting with a letter and ending with a letter or digit, so every resource name derived from it is valid."
  }
}

variable "tags" {
  description = "Tags on every resource that takes them, beside thresh:deployment, which is the name."
  type        = map(string)
  default     = {}
}

variable "deletion_protection" {
  description = "Whether the table refuses deletion. A deployment that is torn down, such as the sandbox, turns it off."
  type        = bool
  default     = true
}

variable "package_dir" {
  description = "The directory holding each function's package, <function>.zip, as mise run package builds them into .thresh/dist."
  type        = string
}

variable "log_retention_days" {
  description = "How long each function's log group keeps its events."
  type        = number
  default     = 30
}

variable "reserved_concurrency" {
  description = "Concurrent executions reserved for each named function, out of the account's Lambda concurrency, so that another deployment in the account can't take them; each is also that function's ceiling. A function left out draws on the account's unreserved pool, of which AWS keeps at least 10."
  type        = map(number)
  default     = {}

  validation {
    condition     = alltrue([for n in values(var.reserved_concurrency) : n >= 0 && floor(n) == n])
    error_message = "A reservation is a whole number of executions, 0 or more."
  }
}

variable "alarm_actions" {
  description = "The ARNs, such as SNS topics', that each alarm notifies when it fires and when it clears. Empty, the alarms change state without notifying anyone."
  type        = list(string)
  default     = []
}

variable "artifact_retention_days" {
  description = "How many days after its creation an artifact in the deployment's storage can be downloaded, after which a lifecycle rule deletes it, as Buildkite's artifact retention does (THRESH_ARTIFACT_RETENTION_DAYS)."
  type        = number
  default     = 30

  validation {
    condition     = var.artifact_retention_days >= 1 && floor(var.artifact_retention_days) == var.artifact_retention_days
    error_message = "artifact_retention_days is a whole number of days, at least 1."
  }
}

variable "global_env_limit" {
  description = "The most environments the deployment runs at once (THRESH_GLOBAL_ENV_LIMIT)."
  type        = number
}

variable "deadlines" {
  description = "Deadline lengths in seconds by kind, such as job_timeout, each set as THRESH_DEADLINE_<KIND>_SECONDS; a kind left out keeps the code's default."
  type        = map(number)
  default     = {}
}

variable "oidc_issuer" {
  description = "The issuer of the OIDC tokens the edge signs for jobs, its URL; null leaves OIDC off, and the edge without kms:Sign."
  type        = string
  default     = null
}

variable "github_app_id" {
  description = "The GitHub App the reactor reports webhook builds' states as and the edge mints each job's GITHUB_TOKEN from, whose private key is the SecureString parameter /thresh/github/app-private-key (docs/webhooks.md, \"Commit statuses\"); null reports nothing, mints no token, and leaves both without the parameter."
  type        = string
  default     = null
}

variable "previous_request_hash_key" {
  description = "The ARN of the request-hash KMS key a rotation replaced, which the API still derives a key from, and may call kms:GenerateMac with, until the receipts hashed under it are deleted (docs/security.md, \"Secrets\"); null outside a rotation."
  type        = string
  default     = null
}

variable "workload_identity" {
  description = "The role whose sessions the edge narrows to one job, and the URL jobs fetch them from; null leaves workload identity off, and the edge without sts:AssumeRole."
  type        = object({ role_arn = string, credentials_url = string })
  default     = null
}

variable "function_environment" {
  description = "Further environment variables by function name, which override the module's."
  type        = map(map(string))
  default     = {}
}

variable "backend" {
  description = "The execution backend the reactor provisions on and the scheduler sizes passes for (THRESH_BACKEND)."
  type        = string

  validation {
    # The backends cmd/reactor and cmd/scheduler accept.
    condition     = contains(["local", "fake", "ec2"], var.backend)
    error_message = "backend must be one the reactor and the scheduler accept: local, fake or ec2."
  }
}

variable "edge_endpoint" {
  description = "The edge's /v3 URL as an environment reaches it (THRESH_EDGE_ENDPOINT)."
  type        = string
}

variable "domain_name" {
  description = "The custom domain the agent API and the native API are served under (ADR 0006)."
  type        = string
}

variable "zone_id" {
  description = "The ID of the Route 53 public hosted zone holding domain_name, where the module adds the certificate's validation records and the domain's alias."
  type        = string
}

variable "environment_image" {
  description = "Whether to declare the EC2 environment image's Image Builder pipeline (docs/adr/0009-packaging-and-deployment.md, \"The EC2 environment image\"), which builds only when started."
  type        = bool
  default     = false
}

variable "image_build_instance_types" {
  description = "Per architecture the environment image is built for, as EC2 names it, the instance types Image Builder may build it on."
  type        = map(list(string))
  default     = { arm64 = ["c7g.large"], x86_64 = ["c7i.large"] }
}

variable "environment_network" {
  description = "Whether to declare the network EC2 environments run in: a VPC with a public subnet per availability zone and an egress-only security group (modules/network)."
  type        = bool
  default     = false
}
