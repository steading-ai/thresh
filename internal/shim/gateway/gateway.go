// Package gateway is the local stand-in for API Gateway
// (docs/adr/0007-local-emulation.md, shim 3). It serves the route table in
// internal/infra/defs/routes over HTTP, turning each request into the
// Lambda event its integration would send, and enforces the HTTP API's
// payload limit and integration timeout and the REST STREAM idle and
// duration limits.
package gateway

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"time"

	"github.com/aws/aws-lambda-go/events"
	"github.com/steading-ai/workshop/log"

	"github.com/steading-ai/thresh/internal/infra/defs/routes"
	"github.com/steading-ai/thresh/internal/shim/streams"
)

// Invoker invokes a function with an event and returns its response, as
// the Lambda Invoke API does. A function error is a response, not an
// error. streams.Pool is the one for functions under the emulator.
type Invoker = streams.Invoker

// StreamHandler serves a REST STREAM route in process: the Lambda handler
// lambdahttp.RESTStream returns.
type StreamHandler func(context.Context, events.APIGatewayProxyRequest) (*events.APIGatewayProxyStreamingResponse, error)

// Gateway serves Routes. Buffered integrations invoke Functions by the
// route's function name; streaming ones call Streams.
type Gateway struct {
	Routes    []routes.Route
	Functions map[string]Invoker
	Streams   map[string]StreamHandler
	// Timeout is the HTTP API's integration timeout; routes.HTTPAPITimeout
	// when zero.
	Timeout time.Duration
	// MaxBody is the largest request body; routes.MaxPayload when zero.
	MaxBody int64
	// StreamIdle and StreamMax bound a streamed response;
	// routes.StreamIdle and routes.StreamMax when zero.
	StreamIdle, StreamMax time.Duration
	Log                   *log.Logger
	Now                   func() time.Time
}

// The bodies API Gateway answers its own errors with.
const (
	msgNotFound   = `{"message":"Not Found"}`
	msgTooLarge   = `{"message":"Request Entity Too Large"}`
	msgInternal   = `{"message":"Internal Server Error"}`
	msgTimeout    = `{"message":"Endpoint request timed out"}`
	msgBadRequest = `{"message":"Bad Request"}`
)

func (g *Gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// Routes match the path as sent, still escaped.
	route, path, ok := routes.Match(g.Routes, r.Method, r.URL.EscapedPath())
	if !ok {
		reply(w, http.StatusNotFound, msgNotFound)
		return
	}
	maxBody := g.MaxBody
	if maxBody == 0 {
		maxBody = routes.MaxPayload
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, maxBody+1))
	if err != nil {
		reply(w, http.StatusBadRequest, `{"message":"Bad Request"}`)
		return
	}
	if int64(len(body)) > maxBody {
		reply(w, http.StatusRequestEntityTooLarge, msgTooLarge)
		return
	}
	in := inbound{r: r, route: route, path: path, body: body, id: newRequestID(), now: g.now()}
	switch route.Integration {
	case routes.HTTPAPI:
		raw, ok := httpAPIPath(path)
		if !ok {
			reply(w, http.StatusBadRequest, msgBadRequest)
			return
		}
		in.path = raw
		g.buffered(w, r, route, in.httpAPIEvent(), decodeHTTPAPI, routes.MaxInvokePayload)
	case routes.RESTBuffered:
		g.buffered(w, r, route, in.restEvent(), decodeREST, 0)
	case routes.RESTStream:
		g.stream(w, r, route, in.restEvent())
	default:
		g.fail(r.Context(), w, route, errors.New("unknown integration "+string(route.Integration)))
	}
}

// invoked logs one invocation of route's function for r, which started
// at start; a stream's is logged as it starts.
func (g *Gateway) invoked(r *http.Request, route routes.Route, start time.Time) {
	if g.Log != nil {
		g.Log.Info(r.Context(), "invoked", "function", route.Function, "route", route.Method+" "+route.Path,
			"method", r.Method, "duration_ms", g.now().Sub(start).Milliseconds())
	}
}

// response is a buffered function response, decoded.
type response struct {
	status  int
	header  http.Header
	body    []byte
	failure bool
}

// buffered invokes route's function with event and writes its response.
// The client gets 504 once the integration timeout passes; the function
// may still be running, as on AWS.
// buffered invokes route's function with event and answers with its
// response. An event over maxEvent, when that is positive, is answered 413
// without invoking anything, as the HTTP API answers an event past
// Lambda's invocation payload; how a REST API answers one is unmeasured.
func (g *Gateway) buffered(w http.ResponseWriter, r *http.Request, route routes.Route, event any, decode func([]byte) (response, error), maxEvent int) {
	inv := g.Functions[route.Function]
	if inv == nil {
		g.fail(r.Context(), w, route, errors.New("no function "+route.Function))
		return
	}
	payload, err := json.Marshal(event)
	if err != nil {
		g.fail(r.Context(), w, route, err)
		return
	}
	if maxEvent > 0 && len(payload) > maxEvent {
		reply(w, http.StatusRequestEntityTooLarge, msgTooLarge)
		return
	}
	timeout := g.Timeout
	if timeout == 0 {
		timeout = routes.HTTPAPITimeout
	}
	ctx, cancel := context.WithTimeout(r.Context(), timeout)
	defer cancel()
	type result struct {
		out []byte
		err error
	}
	done := make(chan result, 1)
	start := g.now()
	go func() {
		out, err := inv.Invoke(ctx, payload)
		done <- result{out, err}
	}()
	var res result
	select {
	case res = <-done:
		g.invoked(r, route, start)
	case <-ctx.Done():
		g.invoked(r, route, start)
		if r.Context().Err() == nil {
			reply(w, http.StatusGatewayTimeout, msgTimeout)
		}
		return
	}
	if res.err != nil {
		g.fail(r.Context(), w, route, res.err)
		return
	}
	resp, err := decode(res.out)
	if err != nil || resp.failure {
		if err == nil {
			err = errors.New("function error")
		}
		g.fail(r.Context(), w, route, err)
		return
	}
	for k, vs := range resp.header {
		for _, v := range vs {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(resp.status)
	_, _ = w.Write(resp.body)
}

// stream calls route's stream handler with event and copies its body to
// the client as the handler writes it, ending the response after
// StreamIdle with nothing written or StreamMax in all.
func (g *Gateway) stream(w http.ResponseWriter, r *http.Request, route routes.Route, event events.APIGatewayProxyRequest) {
	h := g.Streams[route.Function]
	if h == nil {
		g.fail(r.Context(), w, route, errors.New("no stream handler for "+route.Function))
		return
	}
	idle, maxDur := g.StreamIdle, g.StreamMax
	if idle == 0 {
		idle = routes.StreamIdle
	}
	if maxDur == 0 {
		maxDur = routes.StreamMax
	}
	ctx, cancel := context.WithTimeout(r.Context(), maxDur)
	defer cancel()
	// The handler returns once it has sent its metadata; until then the
	// idle and duration limits apply to it too.
	ready := make(chan started, 1)
	g.invoked(r, route, g.now())
	go func() {
		resp, err := h(ctx, event)
		ready <- started{resp, err}
	}()
	first := time.NewTimer(idle)
	var s started
	select {
	case s = <-ready:
		first.Stop()
	case <-first.C:
		cancel()
		g.fail(r.Context(), w, route, errors.New("the stream sent nothing before the idle timeout"))
		go closeLate(ready)
		return
	case <-ctx.Done():
		go closeLate(ready)
		if r.Context().Err() == nil {
			g.fail(r.Context(), w, route, errors.New("the stream sent nothing before its time limit"))
		}
		return
	}
	resp, err := s.resp, s.err
	if err != nil {
		g.fail(r.Context(), w, route, err)
		return
	}
	if c, ok := resp.Body.(io.Closer); ok {
		defer func() { _ = c.Close() }()
	}
	for k, vs := range resp.MultiValueHeaders {
		for _, v := range vs {
			w.Header().Add(k, v)
		}
	}
	for k, v := range resp.Headers {
		if w.Header().Get(k) == "" {
			w.Header().Set(k, v)
		}
	}
	for _, c := range resp.Cookies {
		w.Header().Add("Set-Cookie", c)
	}
	status := resp.StatusCode
	if status == 0 {
		status = http.StatusOK
	}
	w.WriteHeader(status)
	rc := http.NewResponseController(w)
	_ = rc.Flush()
	if resp.Body == nil {
		return
	}
	chunks := make(chan []byte)
	go func() {
		defer close(chunks)
		buf := make([]byte, 32<<10)
		for {
			n, err := resp.Body.Read(buf)
			if n > 0 {
				select {
				case chunks <- bytes.Clone(buf[:n]):
				case <-ctx.Done():
					return
				}
			}
			if err != nil {
				return
			}
		}
	}()
	timer := time.NewTimer(idle)
	defer timer.Stop()
	for {
		select {
		case b, ok := <-chunks:
			if !ok {
				return
			}
			if _, err := w.Write(b); err != nil {
				return
			}
			_ = rc.Flush()
			timer.Reset(idle)
		case <-timer.C:
			return
		case <-ctx.Done():
			return
		}
	}
}

// started is what a stream handler returned.
type started struct {
	resp *events.APIGatewayProxyStreamingResponse
	err  error
}

// closeLate closes the body of a stream the gateway gave up on before the
// handler returned it, so the handler's request is cancelled.
func closeLate(ready <-chan started) {
	s := <-ready
	if s.resp != nil {
		if c, ok := s.resp.Body.(io.Closer); ok {
			_ = c.Close()
		}
	}
}

// fail answers 500, as API Gateway does when the integration fails, and
// logs why without the request's contents.
func (g *Gateway) fail(ctx context.Context, w http.ResponseWriter, route routes.Route, err error) {
	if g.Log != nil {
		g.Log.Error(ctx, "integration failed", "function", route.Function, "error", err.Error())
	}
	reply(w, http.StatusInternalServerError, msgInternal)
}

func (g *Gateway) now() time.Time {
	if g.Now != nil {
		return g.Now()
	}
	return time.Now()
}

func reply(w http.ResponseWriter, status int, body string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = io.WriteString(w, body)
}

// decodeHTTPAPI reads a payload 2.0 response. A response with no
// statusCode is the body of a 200 JSON response
// (https://docs.aws.amazon.com/apigateway/latest/developerguide/http-api-develop-integrations-lambda.html).
func decodeHTTPAPI(out []byte) (response, error) {
	if streams.FunctionError(out) {
		return response{failure: true}, nil
	}
	var probe map[string]json.RawMessage
	if json.Unmarshal(out, &probe) != nil || probe["statusCode"] == nil {
		return response{status: http.StatusOK, header: http.Header{"Content-Type": {"application/json"}}, body: out}, nil
	}
	var res events.APIGatewayV2HTTPResponse
	if err := json.Unmarshal(out, &res); err != nil {
		return response{}, err
	}
	header := http.Header{}
	for k, v := range res.Headers {
		header.Set(k, v)
	}
	for k, vs := range res.MultiValueHeaders {
		header[http.CanonicalHeaderKey(k)] = vs
	}
	for _, c := range res.Cookies {
		header.Add("Set-Cookie", c)
	}
	if header.Get("Content-Type") == "" {
		header.Set("Content-Type", "application/json")
	}
	body, err := decodeBody(res.Body, res.IsBase64Encoded)
	return response{status: res.StatusCode, header: header, body: body}, err
}

// decodeREST reads a REST API proxy response.
func decodeREST(out []byte) (response, error) {
	if streams.FunctionError(out) {
		return response{failure: true}, nil
	}
	var res events.APIGatewayProxyResponse
	if err := json.Unmarshal(out, &res); err != nil {
		return response{}, err
	}
	header := http.Header{}
	for k, v := range res.Headers {
		header.Set(k, v)
	}
	for k, vs := range res.MultiValueHeaders {
		header[http.CanonicalHeaderKey(k)] = vs
	}
	body, err := decodeBody(res.Body, res.IsBase64Encoded)
	return response{status: res.StatusCode, header: header, body: body}, err
}

func decodeBody(body string, b64 bool) ([]byte, error) {
	if !b64 {
		return []byte(body), nil
	}
	return base64.StdEncoding.DecodeString(body)
}

// httpAPIPath is the rawPath a function behind the HTTP API's custom domain
// receives for the path as sent. The domain's front end undoes the path's
// escapes, refusing an invalid one, and the HTTP API undoes the result's
// again, refusing an invalid one with its own 400; a % the second leaves
// is delivered. So %2F reaches the function as a real slash, %252F as
// one too, and %25252F as %2F. Measured on the deployed custom domain in
// thresh#109. net/http's server refuses an invalid escape in the path as
// sent before the shim sees it, as the front end does.
func httpAPIPath(escaped string) (string, bool) {
	once, err := url.PathUnescape(escaped)
	if err != nil {
		return "", false
	}
	twice, err := url.PathUnescape(once)
	if err != nil {
		return "", false
	}
	return twice, true
}
