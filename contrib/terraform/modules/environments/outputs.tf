output "image" {
  description = "The image pipeline's ARN, which `aws imagebuilder start-image-pipeline-execution` starts, and the pins it builds."
  value = {
    pipeline_arn   = aws_imagebuilder_image_pipeline.environment.arn
    base_image     = data.aws_ami.base.id
    agent_version  = local.pins.AGENT_VERSION
    al2023_release = local.pins.AL2023_RELEASE
  }
}
