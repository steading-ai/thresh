variable "name" {
  description = "Prefixes every name the module gives."
  type        = string
}

variable "tags" {
  description = "Tags on every resource that takes them."
  type        = map(string)
}

variable "cidr_block" {
  description = "The environments' VPC's IPv4 range; each availability zone gets a /20 of it."
  type        = string
  default     = "10.42.0.0/16"
}

variable "availability_zones" {
  description = "How many of the Region's availability zones get a subnet; more zones are more Spot capacity pools."
  type        = number
  default     = 3
}
