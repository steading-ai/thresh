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
