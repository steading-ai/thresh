package gateway

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"mime"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/aws/aws-lambda-go/events"

	"github.com/steading-ai/thresh/internal/infra/defs/routes"
)

// BinaryMediaTypes are the REST API's binary media types
// (docs/adr/0006-ingress-and-native-api.md "Topology"): a request body of
// one of them reaches the function base64-encoded.
var BinaryMediaTypes = []string{"application/proto", "application/connect+proto"}

// inbound is what an event is built from: the request, its route, the
// path the function sees and the body as read.
type inbound struct {
	r     *http.Request
	route routes.Route
	path  string
	body  []byte
	id    string
	now   time.Time
}

// encodeBody returns the body as an event carries it. A body with a
// Content-Encoding, or one that isn't UTF-8, goes base64-encoded and
// unmodified, so a gzip log chunk reaches the edge byte for byte. That
// API Gateway's HTTP API does the same with a gzip body is unverified;
// docs/local-limitations.md "Gzip request bodies through the HTTP API"
// records it.
func encodeBody(body []byte, header http.Header, binary bool) (string, bool) {
	if len(body) == 0 {
		return "", false
	}
	if binary || header.Get("Content-Encoding") != "" || !utf8.Valid(body) {
		return base64.StdEncoding.EncodeToString(body), true
	}
	return string(body), false
}

// httpAPIEvent builds an HTTP API payload format 2.0 event
// (https://docs.aws.amazon.com/apigateway/latest/developerguide/http-api-develop-integrations-lambda.html).
func (in inbound) httpAPIEvent() events.APIGatewayV2HTTPRequest {
	routeKey := routes.Default
	if in.route.Path != routes.Default {
		routeKey = in.route.Method + " " + in.route.Path
	}
	headers := map[string]string{
		"host":              in.r.Host,
		"x-forwarded-for":   sourceIP(in.r),
		"x-forwarded-port":  port(in.r),
		"x-forwarded-proto": "http",
	}
	var cookies []string
	for k, vs := range in.r.Header {
		if strings.EqualFold(k, "Cookie") {
			for _, v := range vs {
				for c := range strings.SplitSeq(v, ";") {
					if c = strings.TrimSpace(c); c != "" {
						cookies = append(cookies, c)
					}
				}
			}
			continue
		}
		k = strings.ToLower(k)
		if k == "x-forwarded-for" {
			headers[k] = strings.Join(vs, ",") + ", " + sourceIP(in.r)
			continue
		}
		headers[k] = strings.Join(vs, ",")
	}
	body, b64 := encodeBody(in.body, in.r.Header, false)
	e := events.APIGatewayV2HTTPRequest{
		Version:               "2.0",
		RouteKey:              routeKey,
		RawPath:               in.path,
		RawQueryString:        in.r.URL.RawQuery,
		Cookies:               cookies,
		Headers:               headers,
		QueryStringParameters: joined(in.r.URL.Query()),
		PathParameters:        proxy(in.route.Path, in.path),
		Body:                  body,
		IsBase64Encoded:       b64,
		RequestContext: events.APIGatewayV2HTTPRequestContext{
			RouteKey:     routeKey,
			AccountID:    accountID,
			Stage:        "$default",
			RequestID:    in.id,
			APIID:        apiID,
			DomainName:   in.r.Host,
			DomainPrefix: strings.Split(in.r.Host, ".")[0],
			Time:         in.now.UTC().Format("02/Jan/2006:15:04:05 -0700"),
			TimeEpoch:    in.now.UnixMilli(),
			HTTP: events.APIGatewayV2HTTPRequestContextHTTPDescription{
				Method: in.r.Method,
				// Decoded, as rawPath is not; AWS's examples use plain
				// paths, so which it sends is unverified.
				Path:      decoded(in.path),
				Protocol:  in.r.Proto,
				SourceIP:  sourceIP(in.r),
				UserAgent: in.r.UserAgent(),
			},
		},
	}
	return e
}

// decoded returns path with its escapes undone, or path itself when it
// holds an invalid one.
func decoded(path string) string {
	p, err := url.PathUnescape(path)
	if err != nil {
		return path
	}
	return p
}

// port returns the port the client connected to.
func port(r *http.Request) string {
	if _, p, err := net.SplitHostPort(r.Host); err == nil {
		return p
	}
	return "80"
}

// restEvent builds a REST API Lambda proxy event
// (https://docs.aws.amazon.com/apigateway/latest/developerguide/set-up-lambda-proxy-integrations.html).
func (in inbound) restEvent() events.APIGatewayProxyRequest {
	headers := map[string]string{}
	for k, vs := range in.r.Header {
		headers[k] = vs[len(vs)-1]
	}
	query := in.r.URL.Query()
	single := map[string]string{}
	for k, vs := range query {
		single[k] = vs[len(vs)-1]
	}
	body, b64 := encodeBody(in.body, in.r.Header, binaryMedia(in.r.Header.Get("Content-Type")))
	headers["Host"] = in.r.Host
	headers["X-Forwarded-For"] = sourceIP(in.r)
	if v := in.r.Header.Get("X-Forwarded-For"); v != "" {
		headers["X-Forwarded-For"] = v + ", " + sourceIP(in.r)
	}
	headers["X-Forwarded-Port"] = port(in.r)
	headers["X-Forwarded-Proto"] = "http"
	return events.APIGatewayProxyRequest{
		Resource:                        in.route.Path,
		Path:                            decoded(in.path),
		HTTPMethod:                      in.r.Method,
		Headers:                         headers,
		MultiValueHeaders:               map[string][]string(in.r.Header.Clone()),
		QueryStringParameters:           single,
		MultiValueQueryStringParameters: map[string][]string(query),
		PathParameters:                  proxy(in.route.Path, decoded(in.path)),
		Body:                            body,
		IsBase64Encoded:                 b64,
		RequestContext: events.APIGatewayProxyRequestContext{
			AccountID:        accountID,
			ResourcePath:     in.route.Path,
			Stage:            in.route.Mapping,
			RequestID:        in.id,
			Identity:         events.APIGatewayRequestIdentity{SourceIP: sourceIP(in.r), UserAgent: in.r.UserAgent()},
			HTTPMethod:       in.r.Method,
			APIID:            apiID,
			Path:             in.r.URL.Path,
			DomainName:       in.r.Host,
			RequestTime:      in.now.UTC().Format("02/Jan/2006:15:04:05 -0700"),
			RequestTimeEpoch: in.now.UnixMilli(),
		},
	}
}

// The account and API IDs local events carry.
const (
	accountID = "000000000000"
	apiID     = "local"
)

func binaryMedia(contentType string) bool {
	mt, _, err := mime.ParseMediaType(contentType)
	if err != nil {
		return false
	}
	for _, b := range BinaryMediaTypes {
		if strings.EqualFold(mt, b) {
			return true
		}
	}
	return false
}

// joined gives each query parameter its values joined with commas, as
// payload 2.0 does.
func joined(q url.Values) map[string]string {
	if len(q) == 0 {
		return nil
	}
	m := map[string]string{}
	for k, vs := range q {
		m[k] = strings.Join(vs, ",")
	}
	return m
}

// proxy returns the {proxy+} path parameter of pattern matched by path.
func proxy(pattern, path string) map[string]string {
	prefix, ok := strings.CutSuffix(pattern, "{proxy+}")
	if !ok {
		return nil
	}
	return map[string]string{"proxy": strings.TrimPrefix(path, prefix)}
}

func sourceIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

func newRequestID() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
