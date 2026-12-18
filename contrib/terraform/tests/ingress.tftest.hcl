# Every route defs.json's ingress declares (internal/infra/defs/routes)
# reaches its function through the integration it names, read back from the
# routes and integrations the ingress module builds, and the module builds
# no other route. Run by mise run tf:check with a mocked provider, so it
# needs neither AWS nor credentials.

mock_provider "aws" {
  mock_data "aws_region" {
    defaults = {
      region = "us-east-1"
    }
  }
  mock_resource "aws_apigatewayv2_api" {
    defaults = {
      execution_arn = "arn:aws:execute-api:us-east-1:123456789012:http"
    }
  }
  mock_resource "aws_api_gateway_rest_api" {
    defaults = {
      execution_arn = "arn:aws:execute-api:us-east-1:123456789012:rest"
    }
  }
  mock_resource "aws_acm_certificate" {
    defaults = {
      arn = "arn:aws:acm:us-east-1:123456789012:certificate/mock"
    }
  }
}

# A mock gives every instance of a resource the same ID, so each instance a
# route or an integration names gets its own, and the read-back follows the
# real links.
override_resource {
  target = aws_apigatewayv2_integration.http["edge"]
  values = { id = "integration-edge" }
}

override_resource {
  target = aws_apigatewayv2_integration.http["api"]
  values = { id = "integration-api" }
}

override_resource {
  target = aws_api_gateway_rest_api.mapped["stream"]
  values = { id = "rest-stream", execution_arn = "arn:aws:execute-api:us-east-1:123456789012:rest-stream", root_resource_id = "root-stream" }
}

override_resource {
  target = aws_api_gateway_resource.proxy["stream"]
  values = { id = "resource-stream" }
}

variables {
  defs = jsondecode(file("defs.json"))
  name = "deploy"
  tags = {}
  # Distinct ARNs, so each integration's function can be read back.
  functions = { for f in jsondecode(file("defs.json")).functions : f.name => {
    name = "deploy-${f.name}"
    arn  = "arn:aws:lambda:us-east-1:123456789012:function:deploy-${f.name}"
  } }
  domain = { name = "ci.example.com", zone_id = "Z0123456789ABCDEFGHIJ" }
}

run "every_route_reaches_its_function" {
  command = apply

  module {
    source = "./modules/ingress"
  }

  assert {
    condition = sort([for r in output.routes : jsonencode(r)]) == sort([
      for r in jsondecode(file("defs.json")).ingress.routes : jsonencode(merge({ mapping = "" }, r))
    ])
    error_message = "The routes the module builds aren't defs.json's: ${jsonencode(output.routes)}"
  }

  assert {
    condition     = length(output.routes) == length(aws_apigatewayv2_route.http) + length(aws_api_gateway_method.proxy)
    error_message = "A route was read back twice or not at all."
  }

  assert {
    condition     = aws_apigatewayv2_api.http.disable_execute_api_endpoint && alltrue([for a in aws_api_gateway_rest_api.mapped : a.disable_execute_api_endpoint])
    error_message = "An API serves its execute-api endpoint: the custom domain is the only way in."
  }

  assert {
    condition     = alltrue([for a in aws_api_gateway_rest_api.mapped : a.binary_media_types == tolist(jsondecode(file("defs.json")).ingress.binary_media_types)])
    error_message = "A REST API's binary media types aren't defs.json's."
  }

  assert {
    condition     = alltrue([for i in aws_api_gateway_integration.proxy : i.response_transfer_mode == "BUFFERED" || i.timeout_milliseconds == jsondecode(file("defs.json")).ingress.stream_max_seconds * 1000])
    error_message = "A stream's integration timeout isn't defs.json's stream_max_seconds."
  }

  assert {
    condition     = alltrue([for i in aws_apigatewayv2_integration.http : i.timeout_milliseconds == jsondecode(file("defs.json")).ingress.http_api_timeout_seconds * 1000])
    error_message = "An HTTP API integration's timeout isn't defs.json's http_api_timeout_seconds."
  }

  assert {
    condition     = aws_apigatewayv2_domain_name.this.domain_name_configuration[0].security_policy == "TLS_1_2" && aws_apigatewayv2_domain_name.this.domain_name_configuration[0].endpoint_type == "REGIONAL"
    error_message = "The custom domain isn't Regional with TLS 1.2."
  }

  assert {
    condition     = output.endpoints.agent == "https://ci.example.com/v3" && output.endpoints.api == "https://ci.example.com" && output.endpoints.mappings == { stream = "https://ci.example.com/stream" }
    error_message = "The endpoints aren't the domain's: ${jsonencode(output.endpoints)}"
  }
}
