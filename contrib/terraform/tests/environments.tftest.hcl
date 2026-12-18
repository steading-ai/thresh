# The EC2 environment image's pipelines build images/ami's component, with
# the boot script and unit it holds, on the pinned Ubuntu release, one
# pipeline per architecture the pins name, and only when started. Run by mise run tf:check with a mocked provider, so it needs
# neither AWS nor credentials.

mock_provider "aws" {
  mock_data "aws_region" {
    defaults = {
      region = "us-east-1"
    }
  }
  mock_data "aws_ami" {
    defaults = {
      id = "ami-0123456789abcdef0"
    }
  }
  mock_resource "aws_iam_role" {
    defaults = {
      arn = "arn:aws:iam::123456789012:role/mock"
    }
  }
  mock_resource "aws_imagebuilder_component" {
    defaults = {
      arn = "arn:aws:imagebuilder:us-east-1:123456789012:component/mock/4.15.0/1"
    }
  }
  mock_resource "aws_imagebuilder_image_recipe" {
    defaults = {
      arn = "arn:aws:imagebuilder:us-east-1:123456789012:image-recipe/mock/4.15.0"
    }
  }
  mock_resource "aws_imagebuilder_infrastructure_configuration" {
    defaults = {
      arn = "arn:aws:imagebuilder:us-east-1:123456789012:infrastructure-configuration/mock"
    }
  }
  mock_resource "aws_imagebuilder_distribution_configuration" {
    defaults = {
      arn = "arn:aws:imagebuilder:us-east-1:123456789012:distribution-configuration/mock"
    }
  }
}

variables {
  name                 = "deploy"
  tags                 = {}
  image_dir            = "../../images/ami"
  build_instance_types = { arm64 = ["c7g.large"], x86_64 = ["c7i.large"] }
}

run "the_pinned_image" {
  command = apply

  module {
    source = "./modules/environments"
  }

  assert {
    condition     = strcontains(aws_imagebuilder_component.environment.data, "buildkite-agent-linux-arm64-${output.image.agent_version}.tar.gz")
    error_message = "The component doesn't install the pinned agent."
  }

  assert {
    condition     = strcontains(aws_imagebuilder_component.environment.data, "              exec 3< <(printf '%s\\n' \"$token\")")
    error_message = "The component doesn't carry boot.sh, indented into its content."
  }

  assert {
    condition     = strcontains(aws_imagebuilder_component.environment.data, "              ExecStart=/opt/thresh/boot.sh")
    error_message = "The component doesn't carry thresh-agent.service."
  }

  assert {
    condition     = length(regexall("\\$\\{", aws_imagebuilder_component.environment.data)) == length(regexall("\\$\\{", file("../../images/ami/boot.sh")))
    error_message = "The component holds an interpolation templatefile didn't fill."
  }

  assert {
    condition     = alltrue([for arch, r in aws_imagebuilder_image_recipe.environment : r.parent_image == data.aws_ami.base[arch].id]) && strcontains(file("../../images/ami/VERSIONS"), "UBUNTU_RELEASE=${split("-", output.image.ubuntu)[0]}\n") && strcontains(file("../../images/ami/VERSIONS"), "UBUNTU_SERIAL=${split("-", output.image.ubuntu)[1]}\n")
    error_message = "The recipe doesn't build on the pinned release's image."
  }

  assert {
    condition     = alltrue([for arch, ami in data.aws_ami.base : anytrue([for f in ami.filter : f.name == "name" && contains(f.values, "ubuntu/images/hvm-ssd-gp3/ubuntu-noble-24.04-${arch == "x86_64" ? "amd64" : arch}-server-${split("-", output.image.ubuntu)[1]}")]) && ami.owners == tolist(["099720109477"])])
    error_message = "A base image isn't looked up by the pinned Ubuntu release's name for its architecture, owned by Canonical."
  }

  assert {
    condition     = contains(keys(output.image.pipelines), "arm64") && alltrue([for arch in keys(output.image.pipelines) : contains(split(" ", regex("ARCHES=\"([^\"]*)\"", file("../../images/ami/VERSIONS"))[0]), arch)])
    error_message = "The pipelines aren't one per architecture the pins name, arm64 among them."
  }

  assert {
    condition     = alltrue([for arch, c in aws_imagebuilder_infrastructure_configuration.environment : c.instance_types == toset(var.build_instance_types[arch])]) && alltrue([for arch, d in aws_imagebuilder_distribution_configuration.environment : one(d.distribution[*].ami_distribution_configuration[0].ami_tags["thresh:arch"]) == arch])
    error_message = "An architecture builds on another's instance types, or its images aren't tagged with their architecture."
  }

  assert {
    condition     = !contains(keys(output.image.pipelines), "x86_64") || strcontains(aws_imagebuilder_component.environment.data, "buildkite-agent-linux-amd64-${output.image.agent_version}.tar.gz")
    error_message = "An x86_64 image is built from a component that doesn't install the amd64 agent."
  }

  assert {
    condition     = alltrue([for p in aws_imagebuilder_image_pipeline.environment : length(p.schedule) == 0])
    error_message = "A pipeline builds on a schedule; it builds only when started."
  }

  assert {
    condition     = alltrue([for c in aws_imagebuilder_infrastructure_configuration.environment : c.terminate_instance_on_failure && c.instance_metadata_options[0].http_tokens == "required"])
    error_message = "A failed build would leave its instance, or the build instance allows IMDSv1."
  }

  assert {
    condition     = can(regex("^4\\.15\\.[0-9]+$", aws_imagebuilder_component.environment.version)) && alltrue([for r in aws_imagebuilder_image_recipe.environment : can(regex("^4\\.15\\.[0-9]+$", r.version)) && r.version != aws_imagebuilder_component.environment.version])
    error_message = "The component's and recipe's versions aren't the agent's major and minor with patches derived from their content."
  }

  assert {
    condition     = aws_imagebuilder_component.environment.skip_destroy && alltrue([for p in aws_imagebuilder_image_pipeline.environment : !p.image_tests_configuration[0].image_tests_enabled])
    error_message = "The component's earlier versions would be deleted, or a pipeline would test the image by booting it without a job."
  }
}

