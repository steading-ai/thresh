# The root configuration the deployment epic's sandbox applies (ADR 0009,
# "State"). Its backend's bucket, key and region are given at init with
# -backend-config, after the account gate.

terraform {
  required_version = ">= 1.13.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "6.75.0"
    }
  }

  backend "s3" {
    use_lockfile = true
  }
}

variable "region" {
  description = "The sandbox's Region."
  type        = string
}

variable "edge_endpoint" {
  description = "The edge's /v3 URL as an environment reaches it."
  type        = string
}

variable "domain_name" {
  description = "The sandbox's custom domain."
  type        = string
}

variable "zone_id" {
  description = "The ID of the Route 53 public hosted zone holding domain_name."
  type        = string
}

provider "aws" {
  region = var.region
}

module "thresh" {
  source = "../"

  name                = "thresh-sandbox"
  deletion_protection = false
  package_dir         = "${path.root}/../../../.thresh/dist"
  # Real Spot instances, as prod runs, for the acceptance specs; the smoke
  # specs' synthetic agents need "fake" (docs/development.md, "AWS").
  global_env_limit    = 4
  backend             = "ec2"
  environment_network = true
  edge_endpoint       = var.edge_endpoint
  domain_name         = var.domain_name
  zone_id             = var.zone_id
  # The sandbox issues OIDC tokens so the aws suite can read its discovery
  # and keys; prod leaves OIDC off.
  oidc_issuer = "https://${var.domain_name}"
  tags        = { "thresh:environment" = "sandbox" }
}

output "thresh" {
  description = "Everything the module reports, for the smoke tests and the runbook."
  value       = module.thresh
}
