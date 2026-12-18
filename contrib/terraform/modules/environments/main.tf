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

  component = templatefile("${var.image_dir}/component.yaml", {
    boot_script  = file("${var.image_dir}/boot.sh")
    service_unit = file("${var.image_dir}/thresh-agent.service")
  })

  # Image Builder versions are major.minor.patch, and a version's content
  # can't change. Each version here is the agent's major and minor with a
  # patch derived from what the resource holds, so any change makes a new
  # version beside the old one, which Terraform creates before the
  # pipeline moves to it (https://docs.aws.amazon.com/imagebuilder/latest/userguide/ibhow-semantic-versioning.html).
  agent_minor       = join(".", slice(split(".", local.pins.AGENT_VERSION), 0, 2))
  component_version = "${local.agent_minor}.${parseint(substr(sha256(local.component), 0, 7), 16)}"
  recipe_version    = "${local.agent_minor}.${parseint(substr(sha256("${local.component_version} ${data.aws_ami.base.id}"), 0, 7), 16)}"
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
  version  = local.component_version
  data     = local.component
  # Earlier versions stay, since a recipe that built an image may still
  # name them; they cost nothing.
  skip_destroy = true
  tags         = var.tags

  lifecycle {
    create_before_destroy = true
  }
}

resource "aws_imagebuilder_image_recipe" "environment" {
  name         = "${var.name}-environment"
  version      = local.recipe_version
  parent_image = data.aws_ami.base.id

  component {
    component_arn = aws_imagebuilder_component.environment.arn
  }

  tags = var.tags

  lifecycle {
    create_before_destroy = true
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

  # The image boots boot.sh, which powers off an instance launched without
  # a job's user data, so Image Builder's test instance couldn't run; the
  # EC2 backend's specs test the image instead.
  image_tests_configuration {
    image_tests_enabled = false
  }
}
