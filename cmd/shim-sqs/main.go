// Command shim-sqs is the local stand-in for a Lambda event-source mapping
// from an SQS queue (docs/adr/0007-local-emulation.md). It reads its
// settings from the environment (internal/shim/sqs.FromEnv) and the SQS
// endpoint from AWS_ENDPOINT_URL_SQS, serves its handler on SHIM_LISTEN,
// and runs until it is stopped. With -healthcheck it asks a running shim
// on the same address whether it answers, for the container's
// healthcheck; with -invocations it prints how many times that shim has
// invoked its function.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/sqs"

	shim "github.com/steading-ai/thresh/internal/shim/sqs"
	"github.com/steading-ai/thresh/internal/shim/streams"
)

func main() { os.Exit(exit()) }

func exit() int {
	health := flag.Bool("healthcheck", false, "exit 0 when the shim on SHIM_LISTEN answers")
	invocations := flag.Bool("invocations", false, "print how many times the shim on SHIM_LISTEN has invoked its function")
	flag.Parse()
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	cfg, err := shim.FromEnv(os.Getenv)
	if err != nil {
		log.Error("shim-sqs", "error", err)
		return 1
	}
	switch {
	case *health:
		_, err := get(cfg.Listen, "/ping")
		return report(err)
	case *invocations:
		n, err := get(cfg.Listen, "/invocations")
		if err == nil {
			fmt.Println(n)
		}
		return report(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, cfg, log); err != nil {
		log.Error("shim-sqs", "error", err)
		return 1
	}
	return 0
}

func run(ctx context.Context, cfg shim.Config, log *slog.Logger) error {
	awsCfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		return err
	}
	s := shim.New(cfg, sqs.NewFromConfig(awsCfg), streams.NewPool(cfg.FunctionURLs), log)
	srv := &http.Server{Addr: cfg.Listen, Handler: s.Handler(), ReadHeaderTimeout: 10 * time.Second}
	polled := make(chan error, 1)
	go func() { polled <- s.Run(ctx) }()
	served := make(chan error, 1)
	go func() {
		if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			served <- err
		}
	}()
	log.Info("reading queue", "queue", cfg.Queue, "function", cfg.FunctionName, "replicas", len(cfg.FunctionURLs), "listen", cfg.Listen)
	select {
	case err = <-polled:
	case err = <-served:
		return err
	case <-ctx.Done():
		// The pollers finish what they received before Run returns
		// (shim.Shim.Once), so the process waits for them.
		err = <-polled
	}
	shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return errors.Join(err, srv.Shutdown(shutdown))
}

// get fetches path from the shim listening on listen, on this host.
func get(listen, path string) (string, error) {
	_, port, err := net.SplitHostPort(listen)
	if err != nil {
		return "", err
	}
	c := http.Client{Timeout: 2 * time.Second}
	res, err := c.Get("http://127.0.0.1:" + port + path)
	if err != nil {
		return "", err
	}
	body, err := io.ReadAll(res.Body)
	_ = res.Body.Close()
	if err != nil {
		return "", err
	}
	if res.StatusCode != http.StatusOK {
		return "", fmt.Errorf("%s: %s", path, res.Status)
	}
	return string(body), nil
}

func report(err error) int {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return 0
}
