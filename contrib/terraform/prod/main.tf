# The long-lived deployment Ivy's projects run on. Unlike the sandbox, it
# keeps its table when destroyed by mistake (deletion protection), and it
# runs jobs on the EC2 backend, as instant Spot fleets. Its backend and
# environment limit are inputs. Its state backend's bucket, key and region
# are given at init with -backend-config.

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
  description = "The deployment's Region."
  type        = string
}

variable "domain_name" {
  description = "The deployment's custom domain."
  type        = string
}

variable "zone_id" {
  description = "The ID of the Route 53 public hosted zone holding domain_name."
  type        = string
}

variable "backend" {
  description = "The execution backend (the module's backend variable)."
  type        = string
  default     = "ec2"
}

variable "global_env_limit" {
  description = "The most environments the deployment runs at once."
  type        = number
  default     = 4
}

variable "alarm_email" {
  description = "Where the deployment's alarms send their email. AWS mails it a link to confirm before the first alarm reaches it."
  type        = string
}

provider "aws" {
  region = var.region
}

module "thresh" {
  source = "../"

  name                = "thresh-stead"
  deletion_protection = true
  package_dir         = "${path.root}/../../../.thresh/dist"
  log_retention_days  = 14
  global_env_limit    = var.global_env_limit
  backend             = var.backend
  edge_endpoint       = "https://${var.domain_name}/v3"
  domain_name         = var.domain_name
  zone_id             = var.zone_id
  environment_image   = true
  environment_network = true
  github_app_id       = "6282608" # thresh-stead, installed on ivy/containerfiles
  alarm_actions       = [aws_sns_topic.alarms.arn]
  tags                = { "thresh:environment" = "prod" }

  # The sandbox shares this account's Lambda concurrency; prod's request
  # path keeps these however much of it the sandbox takes.
  reserved_concurrency = { edge = 25, api = 25, reactor = 25 }

  # The job-runner role is declared in signing.tf; its ARN is built from its
  # name, since the role trusts the edge role this module makes.
  workload_identity = {
    role_arn        = "arn:aws:iam::${data.aws_caller_identity.current.account_id}:role/${local.jobs_role_name}"
    credentials_url = "https://${var.domain_name}/env/credentials"
  }
}

output "thresh" {
  description = "Everything the module reports."
  value       = module.thresh
}

resource "aws_sns_topic" "alarms" {
  name = "thresh-stead-alarms"
  tags = { "thresh:environment" = "prod", "thresh:deployment" = "thresh-stead" }
}

resource "aws_sns_topic_subscription" "alarms" {
  topic_arn = aws_sns_topic.alarms.arn
  protocol  = "email"
  endpoint  = var.alarm_email
}
