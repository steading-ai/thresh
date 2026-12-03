# Fixtures

HTTP API payload format 2.0 events the router specs replay through `lambdahttp.HTTPAPI`, shaped from [Working with AWS Lambda proxy integrations for HTTP APIs](https://docs.aws.amazon.com/apigateway/latest/developerguide/http-api-develop-integrations-lambda.html#http-api-develop-integrations-lambda.proxy-format), as each file's `_source` field says. `{{JOB_TOKEN}}` and `{{AGENT_TOKEN}}` stand for tokens the spec issues before replaying the event.

- `job-start.json`: `job.start` for a job whose ID contains `.`, escaped as `%2E` as the agent escapes it.
- `log-chunk-gzip.json`: `logs.chunk.upload` with a gzip body, base64-encoded as API Gateway sends a binary body.
- `agent-only-with-job-token.json`: `agent.connect` presented with a job token.
- `agent-stop-query.json`: `agent.stop` with a repeated query parameter, a header API Gateway joined from repeated values, and cookies.
- `stream-pings.json`: the streaming-pings RPC at the origin's root.
- `unknown-route.json`: a path no operation serves.
