variable "defs" {
  description = "contrib/terraform/defs.json, decoded."
  type        = any
}

variable "name" {
  description = "Names the APIs, and the permissions they hold on the functions."
  type        = string
}

variable "tags" {
  description = "Tags on every resource that takes them."
  type        = map(string)
}

variable "functions" {
  description = "Each function's name and ARN by its name in defs, from the functions module."
  type        = map(object({ name = string, arn = string }))
}

variable "domain" {
  description = "The custom domain every route is served under, and the ID of the Route 53 public hosted zone that holds it."
  type        = object({ name = string, zone_id = string })
}
