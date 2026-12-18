# The EC2 environment image's pipeline builds images/ami's component, with
# the boot script and unit it holds, on the pinned AL2023 release, and only
# when started. Run by mise run tf:check with a mocked provider, so it needs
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
  build_instance_types = ["c7g.large"]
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
    condition     = aws_imagebuilder_image_recipe.environment.parent_image == data.aws_ami.base.id && strcontains(file("../../images/ami/VERSIONS"), "AL2023_RELEASE=${output.image.al2023_release}\n")
    error_message = "The recipe doesn't build on the pinned release's image."
  }

  assert {
    condition     = anytrue([for f in data.aws_ami.base.filter : f.name == "name" && contains(f.values, "al2023-ami-${output.image.al2023_release}.*-kernel-6.18-arm64")]) && data.aws_ami.base.owners == tolist(["amazon"])
    error_message = "The base image isn't looked up by the pinned release's name, owned by Amazon."
  }

  assert {
    condition     = length(aws_imagebuilder_image_pipeline.environment.schedule) == 0
    error_message = "The pipeline builds on a schedule; it builds only when started."
  }

  assert {
    condition     = aws_imagebuilder_infrastructure_configuration.environment.terminate_instance_on_failure && aws_imagebuilder_infrastructure_configuration.environment.instance_metadata_options[0].http_tokens == "required"
    error_message = "A failed build would leave its instance, or the build instance allows IMDSv1."
  }

  assert {
    condition     = can(regex("^4\\.15\\.[0-9]+$", aws_imagebuilder_component.environment.version)) && can(regex("^4\\.15\\.[0-9]+$", aws_imagebuilder_image_recipe.environment.version)) && aws_imagebuilder_component.environment.version != aws_imagebuilder_image_recipe.environment.version
    error_message = "The component's and recipe's versions aren't the agent's major and minor with patches derived from their content."
  }

  assert {
    condition     = aws_imagebuilder_component.environment.skip_destroy && !aws_imagebuilder_image_pipeline.environment.image_tests_configuration[0].image_tests_enabled
    error_message = "The component's earlier versions would be deleted, or the pipeline would test the image by booting it without a job."
  }
}

