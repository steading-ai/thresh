package gateway_test

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"github.com/aws/aws-lambda-go/events"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/lambdahttp"
	"google.golang.org/protobuf/proto"

	threshv1 "github.com/steading-ai/thresh/gen/thresh/v1"
	"github.com/steading-ai/thresh/gen/thresh/v1/threshv1connect"
	"github.com/steading-ai/thresh/internal/infra/defs/routes"
	"github.com/steading-ai/thresh/internal/shim/gateway"
	"github.com/steading-ai/thresh/internal/shim/streams"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// recorded keeps the last event an in-process function received.
type recorded[E any] struct{ last E }

// httpAPI is an in-process HTTP API function serving h, which records the
// events it receives.
func httpAPI(h http.Handler, rec *recorded[events.APIGatewayV2HTTPRequest]) gateway.Invoker {
	serve := lambdahttp.HTTPAPI(h)
	return gateway.Func(func(ctx context.Context, e events.APIGatewayV2HTTPRequest) (events.APIGatewayV2HTTPResponse, error) {
		if rec != nil {
			rec.last = e
		}
		return serve(ctx, e)
	})
}

func gz(b []byte) []byte {
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	_, _ = zw.Write(b)
	_ = zw.Close()
	return buf.Bytes()
}

type builds struct {
	threshv1connect.UnimplementedBuildServiceHandler
}

func (builds) GetBuild(_ context.Context, req *threshv1.GetBuildRequest) (*threshv1.GetBuildResponse, error) {
	if req.GetBuildId() == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, "build_id is required")
	}
	return &threshv1.GetBuildResponse{Build: &threshv1.Build{BuildId: req.GetBuildId(), PipelineSlug: "p", Number: 7}}, nil
}

var _ = Describe("The gateway shim", Label(testsupport.Integration, testsupport.Req(34)), func() {
	var (
		gw     *gateway.Gateway
		server *httptest.Server
	)
	BeforeEach(func() {
		gw = &gateway.Gateway{Routes: routes.Routes, Functions: map[string]gateway.Invoker{}, Streams: map[string]gateway.StreamHandler{}}
		server = httptest.NewServer(gw)
		DeferCleanup(server.Close)
	})

	It("delivers a gzip log chunk to the edge as payload 2.0, base64 and unmodified, and returns its response unchanged", Label(testsupport.Op("logs.chunk.upload")), func(ctx SpecContext) {
		chunk := gz([]byte("hello, log\n"))
		var seen []byte
		var encoding string
		rec := &recorded[events.APIGatewayV2HTTPRequest]{}
		gw.Functions["edge"] = httpAPI(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			seen, _ = io.ReadAll(r.Body)
			encoding = r.Header.Get("Content-Encoding")
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("X-Trace", "t1")
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"ok":true}`))
		}), rec)
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/v3/jobs/J/chunks?sequence=1&offset=0&size=11", bytes.NewReader(chunk))
		req.Header.Set("Content-Encoding", "gzip")
		req.Header.Set("Content-Type", "text/plain")
		resp, err := http.DefaultClient.Do(req)
		Expect(err).NotTo(HaveOccurred())
		defer func() { _ = resp.Body.Close() }()

		e := rec.last
		Expect(e.Version).To(Equal("2.0"))
		Expect(e.RouteKey).To(Equal("ANY /v3/{proxy+}"))
		Expect(e.RawPath).To(Equal("/v3/jobs/J/chunks"))
		Expect(e.RawQueryString).To(Equal("sequence=1&offset=0&size=11"))
		Expect(e.Headers).To(HaveKeyWithValue("content-encoding", "gzip"))
		Expect(e.RequestContext.RequestID).NotTo(BeEmpty())
		Expect(e.RequestContext.HTTP.SourceIP).To(Equal("127.0.0.1"))
		Expect(e.IsBase64Encoded).To(BeTrue())
		decoded, err := base64.StdEncoding.DecodeString(e.Body)
		Expect(err).NotTo(HaveOccurred())
		Expect(decoded).To(Equal(chunk))
		Expect(seen).To(Equal(chunk))
		Expect(encoding).To(Equal("gzip"))

		Expect(resp.StatusCode).To(Equal(http.StatusCreated))
		Expect(resp.Header.Get("X-Trace")).To(Equal("t1"))
		Expect(resp.Header.Get("Content-Type")).To(Equal("application/json"))
		Expect(io.ReadAll(resp.Body)).To(Equal([]byte(`{"ok":true}`)))
	})

	DescribeTable("answers a unary Connect call byte for byte as the handler does directly",
		func(ctx SpecContext, contentType string, body []byte) {
			srv := connect.NewServer()
			threshv1connect.RegisterBuildServiceHandler(srv, builds{})
			mux := http.NewServeMux()
			connecthttp.Mount(mux, srv)
			gw.Functions["api"] = httpAPI(mux, nil)

			call := func(do func(*http.Request) (int, http.Header, []byte)) (int, http.Header, []byte) {
				req, _ := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/thresh.v1.BuildService/GetBuild", bytes.NewReader(body))
				req.Header.Set("Content-Type", contentType)
				return do(req)
			}
			direct := func(req *http.Request) (int, http.Header, []byte) {
				rec := httptest.NewRecorder()
				mux.ServeHTTP(rec, req)
				return rec.Code, rec.Header(), rec.Body.Bytes()
			}
			viaShim := func(req *http.Request) (int, http.Header, []byte) {
				resp, err := http.DefaultClient.Do(req)
				Expect(err).NotTo(HaveOccurred())
				defer func() { _ = resp.Body.Close() }()
				b, err := io.ReadAll(resp.Body)
				Expect(err).NotTo(HaveOccurred())
				return resp.StatusCode, resp.Header, b
			}
			wantCode, wantHeader, wantBody := call(direct)
			gotCode, gotHeader, gotBody := call(viaShim)
			Expect(gotCode).To(Equal(wantCode))
			Expect(gotBody).To(Equal(wantBody))
			for _, h := range []http.Header{gotHeader, wantHeader} {
				h.Del("Date")
				h.Del("Content-Length")
			}
			Expect(gotHeader).To(Equal(wantHeader))
		},
		Entry("a protobuf call", "application/proto", must(proto.Marshal(&threshv1.GetBuildRequest{BuildId: "B1"}))),
		Entry("a JSON call", "application/json", []byte(`{"build_id":"B1"}`)),
		Entry("a call the handler refuses", "application/json", []byte(`{}`)),
	)

	It("streams a REST STREAM response to the client as the handler writes it", Label(testsupport.Req(33)), func(ctx SpecContext) {
		var event events.APIGatewayProxyRequest
		serve := lambdahttp.RESTStream(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/connect+json")
			for i, msg := range []string{"one\n", "two\n"} {
				if i > 0 {
					time.Sleep(2 * time.Second)
				}
				_, _ = io.WriteString(w, msg)
				w.(http.Flusher).Flush()
			}
		}))
		gw.Streams["api"] = func(ctx context.Context, e events.APIGatewayProxyRequest) (*events.APIGatewayProxyStreamingResponse, error) {
			event = e
			return serve(ctx, e)
		}
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/stream/thresh.v1.LogService/WatchLog", strings.NewReader(`{}`))
		req.Header.Set("Content-Type", "application/connect+json")
		start := time.Now()
		resp, err := http.DefaultClient.Do(req)
		Expect(err).NotTo(HaveOccurred())
		defer func() { _ = resp.Body.Close() }()
		lines := bufio.NewReader(resp.Body)
		first, err := lines.ReadString('\n')
		Expect(err).NotTo(HaveOccurred())
		Expect(first).To(Equal("one\n"))
		Expect(time.Since(start)).To(BeNumerically("<", time.Second))
		second, err := lines.ReadString('\n')
		Expect(err).NotTo(HaveOccurred())
		Expect(second).To(Equal("two\n"))
		Expect(time.Since(start)).To(BeNumerically(">=", 2*time.Second))
		Expect(resp.Header.Get("Content-Type")).To(Equal("application/connect+json"))
		Expect(event.Path).To(Equal("/stream/thresh.v1.LogService/WatchLog"), "the base path stays, as the deployed REST API keeps it (thresh#108)")
		Expect(event.RequestContext.Path).To(Equal("/stream/thresh.v1.LogService/WatchLog"))
		Expect(event.Resource).To(Equal("/{proxy+}"))
		Expect(event.PathParameters).To(HaveKeyWithValue("proxy", "thresh.v1.LogService/WatchLog"))
	})

	It("ends a stream that sends nothing for the idle timeout", Label(testsupport.Req(33)), func(ctx SpecContext) {
		gw.StreamIdle = 200 * time.Millisecond
		stopped := make(chan struct{})
		gw.Streams["api"] = lambdahttp.RESTStream(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.WriteString(w, "first\n")
			w.(http.Flusher).Flush()
			<-r.Context().Done()
			close(stopped)
		}))
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/stream/thresh.v1.EventService/WatchEvents", nil)
		resp, err := http.DefaultClient.Do(req)
		Expect(err).NotTo(HaveOccurred())
		defer func() { _ = resp.Body.Close() }()
		Expect(io.ReadAll(resp.Body)).To(Equal([]byte("first\n")))
		Eventually(stopped).Should(BeClosed())
	})

	It("answers 504 when an HTTP API route's function runs past the 30-second integration timeout", Label(testsupport.Op("job.start")), func(ctx SpecContext) {
		gw.Functions["edge"] = httpAPI(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			select {
			case <-r.Context().Done():
			case <-time.After(35 * time.Second):
			}
			w.WriteHeader(http.StatusOK)
		}), nil)
		start := time.Now()
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/v3/jobs/J/start", nil)
		resp, err := http.DefaultClient.Do(req)
		Expect(err).NotTo(HaveOccurred())
		defer func() { _ = resp.Body.Close() }()
		Expect(resp.StatusCode).To(Equal(http.StatusGatewayTimeout))
		Expect(time.Since(start)).To(BeNumerically("~", routes.HTTPAPITimeout, 2*time.Second))
	}, SpecTimeout(time.Minute))

	It("refuses a body over the payload limit with 413 without invoking the function", Label(testsupport.Op("logs.chunk.upload")), func(ctx SpecContext) {
		gw.MaxBody = 1024
		invoked := false
		gw.Functions["edge"] = httpAPI(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { invoked = true }), nil)
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/v3/jobs/J/chunks", bytes.NewReader(make([]byte, 1025)))
		resp, err := http.DefaultClient.Do(req)
		Expect(err).NotTo(HaveOccurred())
		_ = resp.Body.Close()
		Expect(resp.StatusCode).To(Equal(http.StatusRequestEntityTooLarge))
		Expect(invoked).To(BeFalse())
	})

	DescribeTable("answers for itself when the integration fails", Label(testsupport.Op("token.identity")),
		func(ctx SpecContext, function gateway.Invoker, want int) {
			if function != nil {
				gw.Functions["edge"] = function
			}
			req, _ := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/v3/token", nil)
			resp, err := http.DefaultClient.Do(req)
			Expect(err).NotTo(HaveOccurred())
			_ = resp.Body.Close()
			Expect(resp.StatusCode).To(Equal(want))
		},
		Entry("a function error", gateway.Func(func(context.Context, events.APIGatewayV2HTTPRequest) (events.APIGatewayV2HTTPResponse, error) {
			return events.APIGatewayV2HTTPResponse{}, errors.New("boom")
		}), http.StatusInternalServerError),
		Entry("no function for the route", nil, http.StatusInternalServerError),
	)

	It("treats a payload 2.0 response without a statusCode as a JSON body", Label(testsupport.Op("token.identity")), func(ctx SpecContext) {
		gw.Functions["edge"] = gateway.Func(func(context.Context, events.APIGatewayV2HTTPRequest) (map[string]string, error) {
			return map[string]string{"hello": "world"}, nil
		})
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/v3/token", nil)
		resp, err := http.DefaultClient.Do(req)
		Expect(err).NotTo(HaveOccurred())
		defer func() { _ = resp.Body.Close() }()
		Expect(resp.StatusCode).To(Equal(http.StatusOK))
		Expect(resp.Header.Get("Content-Type")).To(Equal("application/json"))
		Expect(io.ReadAll(resp.Body)).To(MatchJSON(`{"hello":"world"}`))
	})

	It("gives the function the path with its escapes undone twice, as the HTTP API's custom domain does, with the host and forwarding headers", Label(testsupport.Op("logs.chunk.upload")), func(ctx SpecContext) {
		var path string
		var host string
		rec := &recorded[events.APIGatewayV2HTTPRequest]{}
		gw.Functions["edge"] = httpAPI(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			path, host = r.URL.Path, r.Host
			w.WriteHeader(http.StatusNoContent)
		}), rec)
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/v3/jobs/a%20b%2Fc%25252Fd/chunks", nil)
		resp, err := http.DefaultClient.Do(req)
		Expect(err).NotTo(HaveOccurred())
		_ = resp.Body.Close()
		Expect(resp.StatusCode).To(Equal(http.StatusNoContent))
		Expect(rec.last.RawPath).To(Equal("/v3/jobs/a b/c%2Fd/chunks"))
		Expect(rec.last.RequestContext.HTTP.Path).To(Equal("/v3/jobs/a b/c%2Fd/chunks"))
		Expect(path).To(Equal("/v3/jobs/a b/c/d/chunks"))
		Expect(host).To(Equal(strings.TrimPrefix(server.URL, "http://")))
		Expect(rec.last.Headers).To(HaveKeyWithValue("x-forwarded-for", "127.0.0.1"))
		Expect(rec.last.Headers).To(HaveKeyWithValue("x-forwarded-proto", "http"))
	})

	It("answers 413, invoking nothing, a body under the HTTP API's limit whose event is past Lambda's invocation payload", Label(testsupport.Req(35)), func(ctx SpecContext) {
		rec := &recorded[events.APIGatewayV2HTTPRequest]{}
		gw.Functions["edge"] = httpAPI(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }), rec)
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/v3/jobs/x/chunks", bytes.NewReader(bytes.Repeat([]byte("a"), routes.MaxInvokePayload+1)))
		req.Header.Set("Content-Type", "text/plain")
		resp, err := http.DefaultClient.Do(req)
		Expect(err).NotTo(HaveOccurred())
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		Expect(resp.StatusCode).To(Equal(http.StatusRequestEntityTooLarge))
		Expect(body).To(MatchJSON(`{"message":"Request Entity Too Large"}`))
		Expect(rec.last.RawPath).To(BeEmpty(), "no invocation")
	})

	It("refuses with 400, invoking nothing, a path whose escapes undone once leave an invalid one", Label(testsupport.Req(35)), func(ctx SpecContext) {
		rec := &recorded[events.APIGatewayV2HTTPRequest]{}
		gw.Functions["edge"] = httpAPI(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }), rec)
		// %25 decodes to a lone %. A path with an invalid escape of its
		// own never reaches the shim: net/http's server refuses it.
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/v3/jobs/a%25b/chunks", nil)
		resp, err := http.DefaultClient.Do(req)
		Expect(err).NotTo(HaveOccurred())
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		Expect(resp.StatusCode).To(Equal(http.StatusBadRequest))
		Expect(body).To(MatchJSON(`{"message":"Bad Request"}`))
		Expect(rec.last.RawPath).To(BeEmpty(), "no invocation")
	})

	It("answers 500 for a stream that sends nothing before the idle timeout, and cancels it", Label(testsupport.Req(33)), func(ctx SpecContext) {
		gw.StreamIdle = 200 * time.Millisecond
		stopped := make(chan struct{})
		gw.Streams["api"] = lambdahttp.RESTStream(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			<-r.Context().Done()
			close(stopped)
		}))
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/stream/thresh.v1.EventService/WatchEvents", nil)
		resp, err := http.DefaultClient.Do(req)
		Expect(err).NotTo(HaveOccurred())
		_ = resp.Body.Close()
		Expect(resp.StatusCode).To(Equal(http.StatusInternalServerError))
		Eventually(stopped).Should(BeClosed())
	})

	It("answers 404 for a path no route serves", func(ctx SpecContext) {
		gw.Routes = []routes.Route{{Method: "GET", Path: "/v3/{proxy+}", Integration: routes.HTTPAPI, Function: "edge"}}
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/elsewhere", nil)
		resp, err := http.DefaultClient.Do(req)
		Expect(err).NotTo(HaveOccurred())
		_ = resp.Body.Close()
		Expect(resp.StatusCode).To(Equal(http.StatusNotFound))
	})
})

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

var _ = Describe("Invoking a function under the emulator", Label(testsupport.Unit, testsupport.Req(34)), func() {
	It("lets a call give up while it waits for a replica, but not once a replica has taken it", func(ctx SpecContext) {
		release := make(chan struct{})
		var calls, finished atomic.Int32
		replica := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			calls.Add(1)
			<-release
			finished.Add(1)
			_, _ = w.Write([]byte(`{}`))
		}))
		DeferCleanup(replica.Close)
		pool := streams.NewPool([]string{replica.URL})

		taken, cancelTaken := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() {
			_, err := pool.Invoke(taken, []byte(`{}`))
			done <- err
		}()
		Eventually(calls.Load).Should(Equal(int32(1)))
		cancelTaken()

		waiting, cancelWaiting := context.WithCancel(ctx)
		cancelWaiting()
		_, err := pool.Invoke(waiting, []byte(`{}`))
		Expect(err).To(MatchError(context.Canceled))

		close(release)
		Eventually(done).Should(Receive(BeNil()))
		Expect(finished.Load()).To(Equal(int32(1)))
		Consistently(calls.Load).Should(Equal(int32(1)))
	})
})
