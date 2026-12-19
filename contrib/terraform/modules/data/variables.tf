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

variable "expiry_days" {
  description = "Days for the lifecycle rules in defs that name a setting, by the setting's name; a rule keeps its days in defs when its setting is missing."
  type        = map(number)
  default     = {}
}
