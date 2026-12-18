# Jobs' AWS identity, and the key container images are signed with.
#
# Images Ivy's projects publish are signed with cosign and an AWS KMS key
# (awskms://), not keyless Sigstore, whose public instance doesn't accept
# Thresh's OIDC issuer. Only jobs of builds of main, not of a pull request,
# in the pipelines named in image_signing_pipelines may sign, through the
# job-runner role the edge narrows to one job and tags with thresh:pipeline,
# thresh:branch and thresh:pull_request (docs/security.md, "Workload
# identity").

variable "image_signing_pipelines" {
  description = "Slugs of the pipelines whose builds of main, not of a pull request, may sign images with the image-signing key (the session tag thresh:pipeline carries the slug)."
  type        = list(string)
  # thresh-signing-spec is the aws suite's signing spec (test/aws), which
  # signs only images in a registry inside its own job.
  default = ["containerfiles", "thresh-signing-spec"]
}

locals {
  jobs_role_name = "thresh-stead-jobs"
}

data "aws_caller_identity" "current" {}

resource "aws_kms_key" "image_signing" {
  description              = "thresh-stead: cosign signatures and attestations on published container images"
  key_usage                = "SIGN_VERIFY"
  customer_master_key_spec = "ECC_NIST_P256"
  deletion_window_in_days  = 30
  tags                     = { "thresh:deployment" = "thresh-stead", "thresh:environment" = "prod" }
}

resource "aws_kms_alias" "image_signing" {
  name          = "alias/thresh-stead-image-signing"
  target_key_id = aws_kms_key.image_signing.key_id
}

data "aws_iam_policy_document" "jobs_trust" {
  statement {
    actions = ["sts:AssumeRole", "sts:TagSession"]
    principals {
      type        = "AWS"
      identifiers = [module.thresh.functions["edge"].role_arn]
    }
  }
}

resource "aws_iam_role" "jobs" {
  name                 = local.jobs_role_name
  description          = "What Thresh jobs may do in AWS; the edge narrows it to one job per session."
  assume_role_policy   = data.aws_iam_policy_document.jobs_trust.json
  max_session_duration = 3600
  tags                 = { "thresh:deployment" = "thresh-stead", "thresh:environment" = "prod" }
}

data "aws_iam_policy_document" "jobs" {
  statement {
    sid       = "SignImages"
    actions   = ["kms:Sign", "kms:GetPublicKey", "kms:DescribeKey"]
    resources = [aws_kms_key.image_signing.arn]
    condition {
      test     = "StringEquals"
      variable = "aws:PrincipalTag/thresh:pipeline"
      # A list that matches nothing when no pipeline is named.
      values = length(var.image_signing_pipelines) > 0 ? var.image_signing_pipelines : ["none"]
    }
    # The edge sets both from the origin of the build's trigger chain, and
    # leaves thresh:branch out for a branch a tag value can't hold, which
    # then matches nothing.
    condition {
      test     = "StringEquals"
      variable = "aws:PrincipalTag/thresh:branch"
      values   = ["main"]
    }
    condition {
      test     = "StringEquals"
      variable = "aws:PrincipalTag/thresh:pull_request"
      values   = ["false"]
    }
  }
}

resource "aws_iam_role_policy" "jobs" {
  name   = "jobs"
  role   = aws_iam_role.jobs.id
  policy = data.aws_iam_policy_document.jobs.json
}

output "image_signing_key" {
  description = "The image-signing key, for cosign's awskms:// reference and the image promoter's public key."
  value = {
    arn   = aws_kms_key.image_signing.arn
    alias = aws_kms_alias.image_signing.name
    uri   = "awskms:///${aws_kms_key.image_signing.arn}"
  }
}

output "jobs_role_arn" {
  value = aws_iam_role.jobs.arn
}
