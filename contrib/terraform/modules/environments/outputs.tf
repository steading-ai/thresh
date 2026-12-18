output "image" {
  description = "The pins the images build from, and per architecture (as AL2023 names it) the image pipeline's ARN, which `aws imagebuilder start-image-pipeline-execution` starts, and the base image it builds on."
  value = {
    agent_version  = local.pins.AGENT_VERSION
    al2023_release = local.pins.AL2023_RELEASE
    pipelines = { for arch in local.arches : arch => {
      pipeline_arn = aws_imagebuilder_image_pipeline.environment[arch].arn
      base_image   = data.aws_ami.base[arch].id
    } }
  }
}
