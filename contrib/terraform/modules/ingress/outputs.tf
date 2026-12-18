output "endpoints" {
  description = "The URLs clients use: the agent's endpoint, the native API's base URL for unary procedures, and each mapping's base URL, by mapping, for server-streaming ones."
  value = {
    agent    = "https://${aws_apigatewayv2_domain_name.this.domain_name}/v3"
    api      = "https://${aws_apigatewayv2_domain_name.this.domain_name}"
    mappings = { for m in local.mappings : m => "https://${aws_apigatewayv2_domain_name.this.domain_name}/${aws_apigatewayv2_api_mapping.mapped[m].api_mapping_key}" }
  }
}

locals {
  # Each resource by ID, grouped, so a lookup that finds more than one
  # instance, as a mocked provider's shared IDs do, reads back as "none".
  http_integration = { for i in aws_apigatewayv2_integration.http : i.id => i... }
  rest_mapping     = { for m, a in aws_api_gateway_rest_api.mapped : a.id => m... }
  rest_resource    = { for r in aws_api_gateway_resource.proxy : r.id => r... }
  # The functions whose ARN an integration's URI names, comma-separated:
  # one, where every function's ARN is distinct.
  http_function = { for id, is in local.http_integration : id => join(",", [for n, g in var.functions : n if one(is).integration_uri == g.arn]) if length(is) == 1 }
  rest_function = { for k, i in aws_api_gateway_integration.proxy : k => join(",", [for n, g in var.functions : n if strcontains(i.uri, "/functions/${g.arn}/")]) }
  # Each REST integration's method, by the method's API, resource and
  # HTTP method, which the integration names.
  rest_method = { for k, i in aws_api_gateway_integration.proxy : k => [
    for m in aws_api_gateway_method.proxy : m
    if m.rest_api_id == i.rest_api_id && m.resource_id == i.resource_id && m.http_method == i.http_method
  ] }
}

output "routes" {
  description = "Every route the APIs serve, read back by following each route to the integration it targets and that integration to its function, in defs.json's ingress route form."
  value = concat(
    [for r in aws_apigatewayv2_route.http : {
      mapping     = ""
      method      = r.route_key == "$default" ? "ANY" : split(" ", r.route_key)[0]
      path        = r.route_key == "$default" ? "$default" : split(" ", r.route_key)[1]
      function    = try(local.http_function[trimprefix(r.target, "integrations/")], "none")
      integration = try(one(local.http_integration[trimprefix(r.target, "integrations/")]).integration_type == "AWS_PROXY" && one(local.http_integration[trimprefix(r.target, "integrations/")]).payload_format_version == "2.0", false) ? "http-api-v2" : "unknown"
    }],
    [for k, i in aws_api_gateway_integration.proxy : {
      mapping  = try(one(local.rest_mapping[i.rest_api_id]), "none")
      method   = length(local.rest_method[k]) == 1 ? local.rest_method[k][0].http_method : "none"
      path     = try("/${one(local.rest_resource[i.resource_id]).path_part}", "none")
      function = local.rest_function[k]
      integration = (
        i.type == "AWS_PROXY" && i.response_transfer_mode == "STREAM" && strcontains(i.uri, "/2021-11-15/functions/") && endswith(i.uri, "/response-streaming-invocations") ? "rest-stream" :
        i.type == "AWS_PROXY" && i.response_transfer_mode == "BUFFERED" && strcontains(i.uri, "/2015-03-31/functions/") ? "rest-buffered" : "unknown"
      )
    }],
  )
}
