variable "name" {
  description = "Prefixes every name the module gives."
  type        = string
}

variable "tags" {
  description = "Tags on every resource that takes them."
  type        = map(string)
}

variable "image_dir" {
  description = "images/ami: the image's pins (VERSIONS), its Image Builder component (component.yaml), boot script (boot.sh) and systemd unit (thresh-agent.service)."
  type        = string
}

variable "bucket" {
  description = "The deployment's bucket, which holds the rendered component under images/environment/."
  type        = string
}

variable "build_instance_types" {
  description = "Per architecture built, as EC2 names it (arm64, x86_64), the instance types Image Builder may build that architecture's image on, which must be of that architecture."
  type        = map(list(string))
}
