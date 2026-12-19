// Command shim-timers is the local stand-in for EventBridge Scheduler
// (docs/adr/0007-local-emulation.md, shim 2). It reads its settings from
// the environment (internal/shim/timers.FromEnv) and the SQS endpoint from
// AWS_ENDPOINT_URL_SQS, serves the Scheduler API, and fires schedules
// until it is stopped. With -healthcheck it asks a running shim on the
// same address whether it answers, for the container's healthcheck.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	// Schedules name IANA zones, and the container has no zoneinfo.
	_ "time/tzdata"

	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/sqs"

	"github.com/steading-ai/thresh/internal/shim/timers"
)

func main() { os.Exit(exit()) }

func exit() int {
	health := flag.Bool("healthcheck", false, "exit 0 when the shim on SHIM_LISTEN answers")
	flag.Parse()
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	cfg, err := timers.FromEnv(os.Getenv)
	if err != nil {
		log.Error("shim-timers", "error", err)
		return 1
	}
	if *health {
		return healthcheck(cfg.Listen)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, cfg, log); err != nil {
		log.Error("shim-timers", "error", err)
		return 1
	}
	return 0
}

func run(ctx context.Context, cfg timers.Config, log *slog.Logger) error {
	awsCfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		return err
	}
	s, err := timers.New(cfg, sqs.NewFromConfig(awsCfg), log)
	if err != nil {
		return err
	}
	srv := &http.Server{Addr: cfg.Listen, Handler: s.Handler(), ReadHeaderTimeout: 10 * time.Second}
	errs := make(chan error, 2)
	go func() { errs <- s.Run(ctx) }()
	go func() {
		if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			errs <- err
		}
	}()
	log.Info("serving", "listen", cfg.Listen, "state", cfg.StateFile, "firing_delay", cfg.FiringDelay, "groups", cfg.Groups)
	select {
	case <-ctx.Done():
	case err := <-errs:
		return err
	}
	shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return srv.Shutdown(shutdown)
}

func healthcheck(listen string) int {
	_, port, err := net.SplitHostPort(listen)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	c := http.Client{Timeout: 2 * time.Second}
	res, err := c.Get("http://127.0.0.1:" + port + "/ping")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	_ = res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return 1
	}
	return 0
}
