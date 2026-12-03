# Local limitations

What the local stack can't show about the deployed system. Each entry says what is untested locally, why, and what must prove it before a deployment relies on it.

## Go response streaming on Lambda

Lambda streams a custom runtime's response only when the runtime sets `Lambda-Runtime-Function-Response-Mode: streaming` on its Runtime API response (<https://docs.aws.amazon.com/lambda/latest/dg/runtimes-custom.html>). `aws-lambda-go` v1.55.1 sets no such header, so whether the native API's streaming procedures stream behind an API Gateway REST STREAM integration is unverified. The local gateway shim invokes handlers directly and streams regardless, so local specs can't detect the gap. The deployment epic verifies it and, if needed, chooses a fallback from `docs/adr/0006-ingress-and-native-api.md`.

## Gzip request bodies through the HTTP API

Agents upload log chunks with `Content-Encoding: gzip` (`docs/specs/008-job-logs.md`). Whether an API Gateway HTTP API passes such a body to Lambda intact, base64-encoded with `isBase64Encoded: true`, is unverified, and the local gateway shim passes bodies through by construction. The deployment epic proves log-chunk upload end to end before relying on it.

## Binary bodies through the REST STREAM integration

The native API's streaming procedures carry protobuf request bodies (`application/proto`, `application/connect+proto`). The REST API lists both as binary media types (`docs/adr/0006-ingress-and-native-api.md`), but whether a binary request body reaches a Lambda behind a STREAM-mode integration unaltered is unverified (<https://docs.aws.amazon.com/apigateway/latest/developerguide/api-gateway-payload-encodings.html>). The local gateway shim passes bodies through by construction. The deployment epic proves a `Watch` call end to end with protobuf encoding; Connect's JSON encoding is the fallback for streaming calls.
