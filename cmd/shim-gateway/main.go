// Command shim-gateway is the local stand-in for API Gateway
// (docs/adr/0007-local-emulation.md, shim 3). It serves the routes of
// internal/infra/defs/routes on SHIM_LISTEN and invokes each buffered
// route's function under the Lambda Runtime Interface Emulator, at most
// one invocation per replica at a time. Streaming routes are served in
// process (ADR 0007): the api function's stream entry point is linked
// into this command and configured by the same THRESH_ variables as the
// function, and a streaming route of any other function answers 500, as
// API Gateway does for an integration that fails. With SHIM_TLS_LISTEN it
// serves the same routes over HTTPS too, with a certificate from a CA it
// keeps in SHIM_TLS_DIR (gateway.LoadTLS).
package main

import (
	"context"
	"errors"
	"flag"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/steading-ai/workshop/lambdahttp"
	"github.com/steading-ai/workshop/log"

	"github.com/steading-ai/thresh/cmd/api/apiserver"

	"github.com/steading-ai/thresh/internal/infra/defs/routes"
	"github.com/steading-ai/thresh/internal/shim/gateway"
	"github.com/steading-ai/thresh/internal/shim/streams"
)

func main() { os.Exit(exit()) }

func exit() int {
	health := flag.Bool("healthcheck", false, "exit 0 when the shim on SHIM_LISTEN answers")
	flag.Parse()
	lg := log.New("shim-gateway")
	cfg, err := gateway.FromEnv(os.Getenv)
	if err != nil {
		lg.Error(context.Background(), "shim-gateway", "error", err.Error())
		return 1
	}
	if *health {
		return healthcheck(cfg.Listen)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, cfg, lg); err != nil {
		lg.Error(ctx, "shim-gateway", "error", err.Error())
		return 1
	}
	return 0
}

func run(ctx context.Context, cfg gateway.Config, lg *log.Logger) error {
	gw := &gateway.Gateway{Routes: routes.Routes, Functions: map[string]gateway.Invoker{}, Streams: map[string]gateway.StreamHandler{}, Log: lg}
	for name, urls := range cfg.FunctionURLs {
		gw.Functions[name] = streams.NewPool(urls)
	}
	s, err := apiserver.Load(nil, os.Getenv)
	if err != nil {
		return err
	}
	api, err := apiserver.Wire(ctx, s)
	if err != nil {
		return err
	}
	gw.Streams["api"] = lambdahttp.RESTStream(api)
	// API Gateway's own limits are enforced by the Gateway; these only
	// keep a stalled client from holding a connection.
	servers := []*http.Server{{Addr: cfg.Listen, Handler: gw, ReadHeaderTimeout: 10 * time.Second}}
	if cfg.TLSListen != "" {
		tc, err := gateway.LoadTLS(cfg.TLSDir, cfg.TLSNames, time.Now())
		if err != nil {
			return err
		}
		servers = append(servers, &http.Server{Addr: cfg.TLSListen, Handler: gw, TLSConfig: tc, ReadHeaderTimeout: 10 * time.Second})
	}
	errs := make(chan error, len(servers))
	for _, srv := range servers {
		go func() {
			var err error
			if srv.TLSConfig != nil {
				err = srv.ListenAndServeTLS("", "")
			} else {
				err = srv.ListenAndServe()
			}
			if !errors.Is(err, http.ErrServerClosed) {
				errs <- err
			}
		}()
	}
	lg.Info(ctx, "serving", "listen", cfg.Listen, "tls_listen", cfg.TLSListen)
	select {
	case <-ctx.Done():
	case err := <-errs:
		return err
	}
	shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var errsOut []error
	for _, srv := range servers {
		errsOut = append(errsOut, srv.Shutdown(shutdown))
	}
	return errors.Join(errsOut...)
}

// healthcheck exits 0 when something accepts connections on listen.
func healthcheck(listen string) int {
	host, port, err := net.SplitHostPort(listen)
	if err != nil {
		return 1
	}
	if host == "" {
		host = "127.0.0.1"
	}
	conn, err := net.DialTimeout("tcp", net.JoinHostPort(host, port), time.Second)
	if err != nil {
		return 1
	}
	_ = conn.Close()
	return 0
}
