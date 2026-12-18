# The ingress of docs/adr/0006-ingress-and-native-api.md "Topology", built
# from defs.json's ingress routes (internal/infra/defs/routes): an HTTP API
# at the domain root, a Regional REST API for each other mapping, and the
# custom domain with its certificate. Both APIs turn off their execute-api
# endpoints, so the domain is the only way in.

data "aws_region" "current" {}

locals {
  ingress = var.defs.ingress

  # The domain root's routes, served by the HTTP API at payload format 2.0.
  http_routes = { for r in local.ingress.routes : "${r.method} ${r.path}" => r if try(r.mapping, "") == "" }
  # The other mappings' routes, each mapping served by a REST API.
  rest_routes = { for r in local.ingress.routes : "${r.mapping} ${r.method} ${r.path}" => r if try(r.mapping, "") != "" }
  mappings    = toset([for r in local.rest_routes : r.mapping])

  # The functions some route invokes, by API.
  http_functions = toset([for r in local.http_routes : r.function])
  rest_functions = { for r in local.rest_routes : "${r.mapping} ${r.function}" => { mapping = r.mapping, function = r.function }... }

  region = data.aws_region.current.region
  # A REST integration invokes a buffered Lambda proxy through Invoke and a
  # streaming one through InvokeWithResponseStream, each with its own URI
  # (https://docs.aws.amazon.com/apigateway/latest/developerguide/response-transfer-mode-lambda.html).
  rest_uri = {
    "rest-buffered" = "arn:aws:apigateway:${local.region}:lambda:path/2015-03-31/functions/%s/invocations"
    "rest-stream"   = "arn:aws:apigateway:${local.region}:lambda:path/2021-11-15/functions/%s/response-streaming-invocations"
  }
}

# The HTTP API.

resource "aws_apigatewayv2_api" "http" {
  name                         = var.name
  protocol_type                = "HTTP"
  disable_execute_api_endpoint = true
  tags                         = var.tags

  lifecycle {
    precondition {
      condition     = alltrue([for r in local.http_routes : r.integration == "http-api-v2"])
      error_message = "A route at the domain root must be an http-api-v2 route: the HTTP API serves the root."
    }
  }
}

resource "aws_apigatewayv2_integration" "http" {
  for_each = local.http_functions

  api_id                 = aws_apigatewayv2_api.http.id
  integration_type       = "AWS_PROXY"
  integration_uri        = var.functions[each.key].arn
  payload_format_version = "2.0"
  timeout_milliseconds   = local.ingress.http_api_timeout_seconds * 1000
}

resource "aws_apigatewayv2_route" "http" {
  for_each = local.http_routes

  api_id    = aws_apigatewayv2_api.http.id
  route_key = each.value.path == "$default" ? "$default" : each.key
  target    = "integrations/${aws_apigatewayv2_integration.http[each.value.function].id}"
}

resource "aws_apigatewayv2_stage" "http" {
  api_id      = aws_apigatewayv2_api.http.id
  name        = "$default"
  auto_deploy = true
  tags        = var.tags
}

resource "aws_lambda_permission" "http" {
  for_each = local.http_functions

  statement_id  = "${var.name}-http"
  action        = "lambda:InvokeFunction"
  function_name = var.functions[each.key].name
  principal     = "apigateway.amazonaws.com"
  source_arn    = "${aws_apigatewayv2_api.http.execution_arn}/*"
}

# A REST API for each mapping.

resource "aws_api_gateway_rest_api" "mapped" {
  for_each = local.mappings

  name                         = "${var.name}-${each.key}"
  binary_media_types           = local.ingress.binary_media_types
  disable_execute_api_endpoint = true
  tags                         = var.tags

  endpoint_configuration {
    types = ["REGIONAL"]
  }

  lifecycle {
    precondition {
      condition = alltrue([for r in local.rest_routes : contains(keys(local.rest_uri), r.integration) && r.path == "/{proxy+}"
      if r.mapping == each.key])
      error_message = "A mapped route must be a rest-buffered or rest-stream route at /{proxy+}: the module builds no other."
    }
  }
}

resource "aws_api_gateway_resource" "proxy" {
  for_each = local.mappings

  rest_api_id = aws_api_gateway_rest_api.mapped[each.key].id
  parent_id   = aws_api_gateway_rest_api.mapped[each.key].root_resource_id
  path_part   = "{proxy+}"
}

resource "aws_api_gateway_method" "proxy" {
  for_each = local.rest_routes

  rest_api_id = aws_api_gateway_rest_api.mapped[each.value.mapping].id
  resource_id = aws_api_gateway_resource.proxy[each.value.mapping].id
  http_method = each.value.method
  # Every route authenticates in the application (ADR 0006).
  authorization = "NONE"
}

resource "aws_api_gateway_integration" "proxy" {
  for_each = local.rest_routes

  rest_api_id             = aws_api_gateway_rest_api.mapped[each.value.mapping].id
  resource_id             = aws_api_gateway_resource.proxy[each.value.mapping].id
  http_method             = aws_api_gateway_method.proxy[each.key].http_method
  type                    = "AWS_PROXY"
  integration_http_method = "POST"
  uri                     = format(local.rest_uri[each.value.integration], var.functions[each.value.function].arn)
  response_transfer_mode  = each.value.integration == "rest-stream" ? "STREAM" : "BUFFERED"
  # A stream may run for as long as defs.json's stream_max_seconds; a
  # buffered integration keeps API Gateway's default.
  timeout_milliseconds = each.value.integration == "rest-stream" ? local.ingress.stream_max_seconds * 1000 : null
}

resource "aws_api_gateway_deployment" "mapped" {
  for_each = local.mappings

  rest_api_id = aws_api_gateway_rest_api.mapped[each.key].id

  triggers = {
    # Every setting of the API's resources, methods and integrations, so a
    # change to any of them deploys the stage again.
    api = sha1(jsonencode([
      aws_api_gateway_rest_api.mapped[each.key].binary_media_types,
      aws_api_gateway_resource.proxy[each.key],
      [for k, r in local.rest_routes : [aws_api_gateway_method.proxy[k], aws_api_gateway_integration.proxy[k]] if r.mapping == each.key],
    ]))
  }

  lifecycle {
    create_before_destroy = true
  }

  depends_on = [aws_api_gateway_integration.proxy]
}

resource "aws_api_gateway_stage" "mapped" {
  for_each = local.mappings

  rest_api_id   = aws_api_gateway_rest_api.mapped[each.key].id
  deployment_id = aws_api_gateway_deployment.mapped[each.key].id
  stage_name    = "live"
  tags          = var.tags
}

resource "aws_lambda_permission" "mapped" {
  for_each = local.rest_functions

  statement_id  = "${var.name}-${each.value[0].mapping}"
  action        = "lambda:InvokeFunction"
  function_name = var.functions[each.value[0].function].name
  principal     = "apigateway.amazonaws.com"
  source_arn    = "${aws_api_gateway_rest_api.mapped[each.value[0].mapping].execution_arn}/*"
}

# The custom domain: Regional, TLS 1.2, with a DNS-validated certificate in
# the consumer's hosted zone
# (https://docs.aws.amazon.com/apigateway/latest/developerguide/rest-api-mappings.html).

resource "aws_acm_certificate" "domain" {
  domain_name       = var.domain.name
  validation_method = "DNS"
  tags              = var.tags

  lifecycle {
    create_before_destroy = true
  }
}

resource "aws_route53_record" "validation" {
  for_each = { for o in aws_acm_certificate.domain.domain_validation_options : o.domain_name => o }

  zone_id         = var.domain.zone_id
  name            = each.value.resource_record_name
  type            = each.value.resource_record_type
  records         = [each.value.resource_record_value]
  ttl             = 300
  allow_overwrite = true
}

resource "aws_acm_certificate_validation" "domain" {
  certificate_arn         = aws_acm_certificate.domain.arn
  validation_record_fqdns = [for r in aws_route53_record.validation : r.fqdn]
}

resource "aws_apigatewayv2_domain_name" "this" {
  domain_name = var.domain.name
  tags        = var.tags

  domain_name_configuration {
    certificate_arn = aws_acm_certificate_validation.domain.certificate_arn
    endpoint_type   = "REGIONAL"
    security_policy = "TLS_1_2"
  }
}

resource "aws_apigatewayv2_api_mapping" "http" {
  api_id      = aws_apigatewayv2_api.http.id
  domain_name = aws_apigatewayv2_domain_name.this.id
  stage       = aws_apigatewayv2_stage.http.id
}

resource "aws_apigatewayv2_api_mapping" "mapped" {
  for_each = local.mappings

  api_id          = aws_api_gateway_rest_api.mapped[each.key].id
  domain_name     = aws_apigatewayv2_domain_name.this.id
  stage           = aws_api_gateway_stage.mapped[each.key].stage_name
  api_mapping_key = each.key
}

resource "aws_route53_record" "domain" {
  zone_id = var.domain.zone_id
  name    = var.domain.name
  type    = "A"

  alias {
    name                   = aws_apigatewayv2_domain_name.this.domain_name_configuration[0].target_domain_name
    zone_id                = aws_apigatewayv2_domain_name.this.domain_name_configuration[0].hosted_zone_id
    evaluate_target_health = false
  }
}
