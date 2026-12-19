# The EC2 environment image's build (docs/adr/0009-packaging-and-deployment.md
# "The EC2 environment image"): an EC2 Image Builder pipeline per
# architecture the pins name, whose recipe applies images/ami/component.yaml
# to the pinned Ubuntu release for that architecture. Every
# pipeline shares the one component, which installs the agent for the
# architecture it runs on. A pipeline has no schedule, so it builds only
# when started.

data "aws_region" "current" {}

locals {
  # images/ami/VERSIONS, as key = value.
  pins = { for l in split("\n", file("${var.image_dir}/VERSIONS")) :
    split("=", l)[0] => trim(join("=", slice(split("=", l), 1, length(split("=", l)))), "\"")
  if length(regexall("^[A-Z0-9_]+=", l)) > 0 }

  # The architectures built, as EC2 names them, and as Canonical's image
  # names do.
  arches    = toset(split(" ", local.pins.ARCHES))
  canonical = { arm64 = "arm64", x86_64 = "amd64" }
  ubuntu    = "${local.pins.UBUNTU_RELEASE}-${local.pins.UBUNTU_SERIAL}"

  component = templatefile("${var.image_dir}/component.yaml", {
    boot_script  = file("${var.image_dir}/boot.sh")
    service_unit = file("${var.image_dir}/thresh-agent.service")
    # The agent's hooks, which boot.sh points it at.
    environment_hook = file("${var.image_dir}/../hooks/environment")
  })

  # Where the rendered component is kept, for Image Builder to read.
  component_key = "images/environment/component.yaml"
  component_uri = "s3://${var.bucket}/${local.component_key}"

  # Image Builder versions are major.minor.patch, and a version's content
  # can't change. Each version here is the agent's major and minor with a
  # patch derived from what the resource holds, the component's uri and
  # content, so any change makes a new version beside the old one, which
  # Terraform creates before the pipeline moves to it (https://docs.aws.amazon.com/imagebuilder/latest/userguide/ibhow-semantic-versioning.html).
  agent_minor       = join(".", slice(split(".", local.pins.AGENT_VERSION), 0, 2))
  component_version = "${local.agent_minor}.${parseint(substr(sha256("${local.component_uri}\n${local.component}"), 0, 7), 16)}"
  recipe_version = { for arch in local.arches :
    arch => "${local.agent_minor}.${parseint(substr(sha256("${local.component_version} ${data.aws_ami.base[arch].id}"), 0, 7), 16)}"
  }
}

# The pinned Ubuntu release and serial's server image, by the name
# Canonical publishes it under, owned by Canonical's account
# (https://documentation.ubuntu.com/aws/aws-how-to/instances/find-ubuntu-images/).
data "aws_ami" "base" {
  for_each = local.arches

  owners      = ["099720109477"]
  most_recent = true

  filter {
    name   = "name"
    values = ["ubuntu/images/hvm-ssd-gp3/ubuntu-${local.pins.UBUNTU_CODENAME}-${local.pins.UBUNTU_RELEASE}-${local.canonical[each.key]}-server-${local.pins.UBUNTU_SERIAL}"]
  }

  filter {
    name   = "architecture"
    values = [each.key]
  }
}

# The rendered component, which Image Builder reads with the deployer's
# identity when it creates a version. Passing it by uri rather than as data
# lifts the 16,000-character cap on inline data
# (https://docs.aws.amazon.com/imagebuilder/latest/APIReference/API_CreateComponent.html).
resource "aws_s3_object" "component" {
  bucket       = var.bucket
  key          = local.component_key
  content      = local.component
  content_type = "application/yaml"
}

resource "aws_imagebuilder_component" "environment" {
  name     = "${var.name}-environment"
  platform = "Linux"
  version  = local.component_version
  uri      = local.component_uri
  # The object must hold this content before Image Builder reads it.
  depends_on = [aws_s3_object.component]
  # Earlier versions stay, since a recipe that built an image may still
  # name them; they cost nothing.
  skip_destroy = true
  tags         = var.tags

  lifecycle {
    create_before_destroy = true
  }
}

resource "aws_imagebuilder_image_recipe" "environment" {
  for_each = local.arches

  name         = "${var.name}-environment-${each.key}"
  version      = local.recipe_version[each.key]
  parent_image = data.aws_ami.base[each.key].id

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
  for_each = local.arches

  name                          = "${var.name}-environment-${each.key}"
  instance_profile_name         = aws_iam_instance_profile.build.name
  instance_types                = var.build_instance_types[each.key]
  terminate_instance_on_failure = true
  tags                          = var.tags

  instance_metadata_options {
    http_tokens = "required"
  }

  depends_on = [aws_iam_role_policy_attachment.build]
}

resource "aws_imagebuilder_distribution_configuration" "environment" {
  for_each = local.arches

  name = "${var.name}-environment-${each.key}"

  distribution {
    region = data.aws_region.current.region

    ami_distribution_configuration {
      name = "${var.name}-environment-${each.key}-${local.pins.AGENT_VERSION}-{{ imagebuilder:buildDate }}"
      ami_tags = merge(var.tags, {
        "thresh:agent-version" = local.pins.AGENT_VERSION
        "thresh:ubuntu"        = local.ubuntu
        "thresh:arch"          = each.key
      })
    }
  }

  tags = var.tags
}

resource "aws_imagebuilder_image_pipeline" "environment" {
  for_each = local.arches

  name                             = "${var.name}-environment-${each.key}"
  image_recipe_arn                 = aws_imagebuilder_image_recipe.environment[each.key].arn
  infrastructure_configuration_arn = aws_imagebuilder_infrastructure_configuration.environment[each.key].arn
  distribution_configuration_arn   = aws_imagebuilder_distribution_configuration.environment[each.key].arn
  tags                             = var.tags

  # The image boots boot.sh, which powers off an instance launched without
  # a job's user data, so Image Builder's test instance couldn't run; the
  # EC2 backend's specs test the image instead.
  image_tests_configuration {
    image_tests_enabled = false
  }
}
