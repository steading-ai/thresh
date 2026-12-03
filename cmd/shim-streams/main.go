// Command shim-streams is the local stand-in for the reactor's Lambda
// event-source mapping (docs/adr/0007-local-emulation.md, shim 1). It reads
// its settings from the environment (internal/shim/streams.FromEnv) and the
// AWS endpoints from AWS_ENDPOINT_URL_<SERVICE>, and runs until it is
// stopped.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/dynamodbstreams"
	"github.com/aws/aws-sdk-go-v2/service/sqs"

	"github.com/steading-ai/thresh/internal/shim/streams"
)

func main() { os.Exit(exit()) }

func exit() int {
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, log); err != nil {
		log.Error("shim-streams", "error", err)
		return 1
	}
	return 0
}

func run(ctx context.Context, log *slog.Logger) error {
	cfg, err := streams.FromEnv(os.Getenv)
	if err != nil {
		return err
	}
	awsCfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		return err
	}
	db := dynamodb.NewFromConfig(awsCfg)
	streamArn, partitionKey, err := source(ctx, db, cfg, log)
	if err != nil {
		return err
	}
	log.Info("reading stream", "stream", streamArn, "function", cfg.FunctionName, "replicas", len(cfg.FunctionURLs))
	s := streams.New(cfg, streamArn, partitionKey,
		dynamodbstreams.NewFromConfig(awsCfg), sqs.NewFromConfig(awsCfg), streams.NewPool(cfg.FunctionURLs), log)
	return s.Run(ctx)
}

// source returns the stream's ARN and its table's partition key
// attribute, waiting for a table that doesn't exist yet or has no stream:
// the stack provisions the table after its containers start.
func source(ctx context.Context, db *dynamodb.Client, cfg streams.Config, log *slog.Logger) (streamArn, partitionKey string, err error) {
	table := cfg.Table
	if cfg.EventSourceArn != "" {
		// arn:aws:dynamodb:<region>:<account>:table/<name>/stream/<label>
		_, rest, _ := strings.Cut(cfg.EventSourceArn, ":table/")
		table, _, _ = strings.Cut(rest, "/")
	}
	if table == "" {
		return "", "", fmt.Errorf("no table in %s=%q", streams.EnvEventSourceArn, cfg.EventSourceArn)
	}
	for {
		out, err := db.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: &table})
		var missing *ddbtypes.ResourceNotFoundException
		switch {
		case err == nil && out.Table.LatestStreamArn != nil:
			for _, k := range out.Table.KeySchema {
				if k.KeyType == ddbtypes.KeyTypeHash {
					partitionKey = aws.ToString(k.AttributeName)
				}
			}
			streamArn = cfg.EventSourceArn
			if streamArn == "" {
				streamArn = aws.ToString(out.Table.LatestStreamArn)
			}
			return streamArn, partitionKey, nil
		case err == nil:
			log.Info("waiting for the table's stream", "table", table)
		case errors.As(err, &missing):
			log.Info("waiting for the table", "table", table)
		default:
			return "", "", err
		}
		select {
		case <-ctx.Done():
			return "", "", ctx.Err()
		case <-time.After(time.Second):
		}
	}
}
