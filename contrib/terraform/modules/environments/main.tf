# The EC2 environment image's build (docs/adr/0009-packaging-and-deployment.md
# "The EC2 environment image"): an EC2 Image Builder pipeline whose recipe
# applies images/ami/component.yaml to the pinned Amazon Linux 2023 release.
# The pipeline has no schedule, so it builds only when started.

data "aws_region" "current" {}

locals {
  # images/ami/VERSIONS, as key = value.
  pins = { for l in split("\n", file("${var.image_dir}/VERSIONS")) :
    split("=", l)[0] => trim(join("=", slice(split("=", l), 1, length(split("=", l)))), "\"")
  if length(regexall("^[A-Z0-9_]+=", l)) > 0 }
}

# The release's image, by the name format
# https://docs.aws.amazon.com/linux/al2023/ug/ec2.html gives, owned by
# Amazon; the newest build of the release if it has several.
data "aws_ami" "base" {
  owners      = ["amazon"]
  most_recent = true

  filter {
    name   = "name"
    values = ["al2023-ami-${local.pins.AL2023_RELEASE}.*-kernel-${local.pins.AL2023_KERNEL}-${local.pins.AL2023_ARCH}"]
  }

  filter {
    name   = "architecture"
    values = [local.pins.AL2023_ARCH]
  }
}

resource "aws_imagebuilder_component" "environment" {
  name     = "${var.name}-environment"
  platform = "Linux"
  # A component version can't change its document, so the version is the
  # agent's, and any other change to the document replaces the component.
  version = local.pins.AGENT_VERSION
  data = templatefile("${var.image_dir}/component.yaml", {
    boot_script  = file("${var.image_dir}/boot.sh")
    service_unit = file("${var.image_dir}/thresh-agent.service")
  })
  tags = var.tags
}

resource "aws_imagebuilder_image_recipe" "environment" {
  name         = "${var.name}-environment"
  version      = local.pins.AGENT_VERSION
  parent_image = data.aws_ami.base.id

  component {
    component_arn = aws_imagebuilder_component.environment.arn
  }

  tags = var.tags

  lifecycle {
    replace_triggered_by = [aws_imagebuilder_component.environment]
  }
}

# The build instance's identity: what Image Builder and Systems Manager
# need to run the build on it
# (https://docs.aws.amazon.com/imagebuilder/latest/userguide/image-builder-setting-up.html).
resource "aws_iam_role" "build" {
  name = "${var.name}-environment-build"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "ec2.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
  tags = var.tags
}

resource "aws_iam_role_policy_attachment" "build" {
  for_each = toset([
    "arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore",
    "arn:aws:iam::aws:policy/EC2InstanceProfileForImageBuilder",
  ])

  role       = aws_iam_role.build.name
  policy_arn = each.key
}

resource "aws_iam_instance_profile" "build" {
  name = "${var.name}-environment-build"
  role = aws_iam_role.build.name
  tags = var.tags
}

resource "aws_imagebuilder_infrastructure_configuration" "environment" {
  name                          = "${var.name}-environment"
  instance_profile_name         = aws_iam_instance_profile.build.name
  instance_types                = var.build_instance_types
  terminate_instance_on_failure = true
  tags                          = var.tags

  instance_metadata_options {
    http_tokens = "required"
  }

  depends_on = [aws_iam_role_policy_attachment.build]
}

resource "aws_imagebuilder_distribution_configuration" "environment" {
  name = "${var.name}-environment"

  distribution {
    region = data.aws_region.current.region

    ami_distribution_configuration {
      name = "${var.name}-environment-${local.pins.AGENT_VERSION}-{{ imagebuilder:buildDate }}"
      ami_tags = merge(var.tags, {
        "thresh:agent-version" = local.pins.AGENT_VERSION
        "thresh:al2023"        = local.pins.AL2023_RELEASE
      })
    }
  }

  tags = var.tags
}

resource "aws_imagebuilder_image_pipeline" "environment" {
  name                             = "${var.name}-environment"
  image_recipe_arn                 = aws_imagebuilder_image_recipe.environment.arn
  infrastructure_configuration_arn = aws_imagebuilder_infrastructure_configuration.environment.arn
  distribution_configuration_arn   = aws_imagebuilder_distribution_configuration.environment.arn
  tags                             = var.tags
}
