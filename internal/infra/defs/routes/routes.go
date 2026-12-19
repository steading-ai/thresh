// Package routes is the ingress route table of
// docs/adr/0006-ingress-and-native-api.md "Topology", as data: each route
// names its API, its integration type and the function it invokes. The
// local gateway shim (cmd/shim-gateway) serves it, and the deployment
// generates the real API Gateway routes and mappings from it.
package routes

import (
	"strings"
	"time"
)

// Integration is how API Gateway invokes a route's function and returns
// its response.
type Integration string

// The integrations.
const (
	// HTTPAPI is an HTTP API Lambda proxy integration with payload format
	// 2.0. Whether it delivers a gzip request body intact is unverified:
	// docs/local-limitations.md "Gzip request bodies through the HTTP API"
	// (https://docs.aws.amazon.com/apigateway/latest/developerguide/http-api-develop-integrations-lambda.html).
	HTTPAPI Integration = "http-api-v2"
	// RESTBuffered is a REST API Lambda proxy integration with a buffered
	// response.
	RESTBuffered Integration = "rest-buffered"
	// RESTStream is a REST API Lambda proxy integration in STREAM response
	// transfer mode
	// (https://docs.aws.amazon.com/apigateway/latest/developerguide/response-transfer-mode-lambda.html).
	RESTStream Integration = "rest-stream"
)

// Limits API Gateway applies, with
// https://docs.aws.amazon.com/apigateway/latest/developerguide/http-api-quotas.html
// and
// https://docs.aws.amazon.com/apigateway/latest/developerguide/response-transfer-mode.html
// as sources.
const (
	// HTTPAPITimeout is the HTTP API's integration timeout.
	HTTPAPITimeout = 30 * time.Second
	// MaxPayload is the largest request body an HTTP API takes.
	MaxPayload = 10 << 20
	// MaxInvokePayload is the largest event Lambda takes in a synchronous
	// invocation; the HTTP API answers a larger one 413
	// (https://docs.aws.amazon.com/lambda/latest/dg/gettingstarted-limits.html).
	MaxInvokePayload = 6 << 20
	// StreamIdle is how long a Regional REST STREAM response may send
	// nothing before API Gateway ends it.
	StreamIdle = 5 * time.Minute
	// StreamMax is the longest a REST STREAM response may run.
	StreamMax = 15 * time.Minute
)

// BinaryMediaTypes are the REST APIs' binary media types
// (docs/adr/0006-ingress-and-native-api.md "Topology"): a request body of
// one of them reaches the function base64-encoded.
var BinaryMediaTypes = []string{"application/proto", "application/connect+proto"}

// Route is one route of one API.
type Route struct {
	// Mapping is the custom domain's API mapping the route's API sits
	// under, "" for the domain root. API Gateway strips it from the path
	// before invoking the function.
	Mapping string
	// Method is the HTTP method, or "ANY".
	Method string
	// Path is the route's path, where a final {proxy+} matches one or more
	// segments, or "$default" for the API's default route.
	Path        string
	Integration Integration
	// Function is the name of the function the route invokes, as
	// defs.Functions names it.
	Function string
}

// Default is the path of an API's default route.
const Default = "$default"

// Routes is every route, as docs/adr/0006-ingress-and-native-api.md
// "Topology" lists them.
var Routes = []Route{
	{Method: "ANY", Path: "/v3/{proxy+}", Integration: HTTPAPI, Function: "edge"},
	{Method: "GET", Path: "/.well-known/{proxy+}", Integration: HTTPAPI, Function: "edge"},
	{Method: "GET", Path: "/env/credentials", Integration: HTTPAPI, Function: "edge"},
	{Method: "ANY", Path: Default, Integration: HTTPAPI, Function: "api"},
	{Mapping: "stream", Method: "ANY", Path: "/{proxy+}", Integration: RESTStream, Function: "api"},
}

// Match returns the route serving method and path in routes, and the path
// its function sees, with the route's mapping stripped. An API's routes
// match before its default route, and a mapping's API before the root's.
// It reports false when no route serves the request.
func Match(routes []Route, method, path string) (Route, string, bool) {
	for _, mapped := range []bool{true, false} {
		var fallback *Route
		var fallbackPath string
		for i := range routes {
			r := &routes[i]
			rest, ok := strip(r.Mapping, path)
			if (r.Mapping != "") != mapped || !ok || (r.Method != "ANY" && r.Method != method) {
				continue
			}
			if r.Path == Default {
				if fallback == nil {
					fallback, fallbackPath = r, rest
				}
				continue
			}
			if matches(r.Path, rest) {
				return *r, rest, true
			}
		}
		if fallback != nil {
			return *fallback, fallbackPath, true
		}
	}
	return Route{}, "", false
}

// strip removes mapping's path from path.
func strip(mapping, path string) (string, bool) {
	if mapping == "" {
		return path, true
	}
	prefix := "/" + mapping
	switch {
	case path == prefix:
		return "/", true
	case strings.HasPrefix(path, prefix+"/"):
		return path[len(prefix):], true
	}
	return "", false
}

// matches reports whether path matches pattern, whose final {proxy+}
// segment matches one or more segments.
func matches(pattern, path string) bool {
	if prefix, ok := strings.CutSuffix(pattern, "{proxy+}"); ok {
		return strings.HasPrefix(path, prefix) && len(path) > len(prefix)
	}
	return pattern == path
}
