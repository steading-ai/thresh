variable "defs" {
  description = "contrib/terraform/defs.json, decoded."
  type        = any
}

variable "name" {
  description = "Replaces the leading \"thresh\" of every name in defs."
  type        = string
}

variable "tags" {
  description = "Tags on every resource that takes them."
  type        = map(string)
}

variable "deletion_protection" {
  description = "Whether the table refuses deletion."
  type        = bool
}
