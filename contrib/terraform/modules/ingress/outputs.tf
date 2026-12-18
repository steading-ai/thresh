output "endpoints" {
  description = "The URLs clients use: the agent's endpoint, the native API's base URL for unary procedures, and each mapping's base URL, by mapping, for server-streaming ones."
  value = {
    agent    = "https://${aws_apigatewayv2_domain_name.this.domain_name}/v3"
    api      = "https://${aws_apigatewayv2_domain_name.this.domain_name}"
    mappings = { for m in local.mappings : m => "https://${aws_apigatewayv2_domain_name.this.domain_name}/${aws_apigatewayv2_api_mapping.mapped[m].api_mapping_key}" }
  }
}

output "apis" {
  description = "The HTTP API's ID, and each REST API's ID by mapping."
  value = {
    http   = aws_apigatewayv2_api.http.id
    mapped = { for m, a in aws_api_gateway_rest_api.mapped : m => a.id }
  }
}

locals {
  # The functions whose ARN an integration's URI names, comma-separated:
  # one, where every function's ARN is distinct.
  http_function = { for f, i in aws_apigatewayv2_integration.http : f => join(",", [for n, g in var.functions : n if i.integration_uri == g.arn]) }
  rest_function = { for k, i in aws_api_gateway_integration.proxy : k => join(",", [for n, g in var.functions : n if strcontains(i.uri, "/functions/${g.arn}/")]) }
}

output "routes" {
  description = "Every route the APIs serve, read back from the routes and the integrations they target, in defs.json's ingress route form."
  value = concat(
    [for k, r in aws_apigatewayv2_route.http : {
      mapping     = ""
      method      = r.route_key == "$default" ? "ANY" : split(" ", r.route_key)[0]
      path        = r.route_key == "$default" ? "$default" : split(" ", r.route_key)[1]
      function    = local.http_function[local.http_routes[k].function]
      integration = aws_apigatewayv2_integration.http[local.http_routes[k].function].integration_type == "AWS_PROXY" && aws_apigatewayv2_integration.http[local.http_routes[k].function].payload_format_version == "2.0" ? "http-api-v2" : "unknown"
    }],
    [for k, m in aws_api_gateway_method.proxy : {
      mapping  = local.rest_routes[k].mapping
      method   = m.http_method
      path     = "/${aws_api_gateway_resource.proxy[local.rest_routes[k].mapping].path_part}"
      function = local.rest_function[k]
      integration = (
        aws_api_gateway_integration.proxy[k].response_transfer_mode == "STREAM" && strcontains(aws_api_gateway_integration.proxy[k].uri, "/2021-11-15/functions/") && endswith(aws_api_gateway_integration.proxy[k].uri, "/response-streaming-invocations") ? "rest-stream" :
        aws_api_gateway_integration.proxy[k].response_transfer_mode == "BUFFERED" && strcontains(aws_api_gateway_integration.proxy[k].uri, "/2015-03-31/functions/") ? "rest-buffered" : "unknown"
      )
    }],
  )
}
