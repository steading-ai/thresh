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

variable "build_instance_types" {
  description = "The instance types Image Builder may build the image on, which must be arm64, as the image is."
  type        = list(string)
}
