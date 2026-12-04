// Command shim-sqs is the local stand-in for a Lambda event-source mapping
// from an SQS queue (docs/adr/0007-local-emulation.md). It reads its
// settings from the environment (internal/shim/sqs.FromEnv) and the SQS
// endpoint from AWS_ENDPOINT_URL_SQS, and runs until it is stopped.
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/sqs"

	shim "github.com/steading-ai/thresh/internal/shim/sqs"
	"github.com/steading-ai/thresh/internal/shim/streams"
)

func main() { os.Exit(exit()) }

func exit() int {
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, log); err != nil {
		log.Error("shim-sqs", "error", err)
		return 1
	}
	return 0
}

func run(ctx context.Context, log *slog.Logger) error {
	cfg, err := shim.FromEnv(os.Getenv)
	if err != nil {
		return err
	}
	awsCfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		return err
	}
	log.Info("reading queue", "queue", cfg.Queue, "function", cfg.FunctionName, "replicas", len(cfg.FunctionURLs))
	return shim.New(cfg, sqs.NewFromConfig(awsCfg), streams.NewPool(cfg.FunctionURLs), log).Run(ctx)
}
