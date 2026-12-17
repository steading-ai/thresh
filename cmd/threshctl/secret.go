package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"

	"github.com/steading-ai/thresh/internal/adapters/secrets"
	"github.com/steading-ai/thresh/internal/domain/secret"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/store/items"
)

type secretOptions struct {
	action, cluster, pipeline, table, key string
}

func runSecret(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	o, err := parseSecret(args, stderr)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, "threshctl:", err)
		return 2
	}
	if err := applySecret(ctx, o, stdin); err != nil {
		_, _ = fmt.Fprintf(stderr, "threshctl secret %s: %v\n", o.action, err)
		return 1
	}
	_, _ = fmt.Fprintf(stdout, "threshctl secret %s: %s\n", o.action, o.key)
	return 0
}

func parseSecret(args []string, stderr io.Writer) (secretOptions, error) {
	var o secretOptions
	if len(args) == 0 || (args[0] != "put" && args[0] != "delete") {
		return o, errUsage
	}
	o.action = args[0]
	fs := flag.NewFlagSet("secret "+o.action, flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&o.cluster, "cluster", "", "the name of the cluster the secret belongs to")
	fs.StringVar(&o.pipeline, "pipeline", "", "the slug of the pipeline the secret belongs to")
	fs.StringVar(&o.table, "table", defs.Thresh.Name, "the table that names clusters and pipelines")
	if err := fs.Parse(args[1:]); err != nil {
		return o, err
	}
	if fs.NArg() != 1 || (o.cluster == "") == (o.pipeline == "") {
		return o, errUsage
	}
	o.key = fs.Arg(0)
	return o, nil
}

func applySecret(ctx context.Context, o secretOptions, stdin io.Reader) error {
	table, err := openTable(ctx, o.table)
	if err != nil {
		return err
	}
	cfg := items.Config{Table: table}
	var scope secret.Scope
	if o.cluster != "" {
		c, err := cfg.ClusterNamed(ctx, o.cluster)
		if err != nil {
			return fmt.Errorf("cluster %q: %w", o.cluster, err)
		}
		scope = secret.Scope{Kind: secret.Cluster, ID: c.ID}
	} else {
		p, err := cfg.PipelineSlugged(ctx, o.pipeline)
		if err != nil {
			return fmt.Errorf("pipeline %q: %w", o.pipeline, err)
		}
		scope = secret.Scope{Kind: secret.Pipeline, ID: p.ID}
	}
	values, err := secrets.Open(ctx)
	if err != nil {
		return err
	}
	svc := &secret.Service{Values: values, Meta: items.Secrets{Table: table}}
	if o.action == "delete" {
		// A key with no record has had any value removed: deleting it
		// again succeeds.
		if err := svc.Delete(ctx, scope, o.key, nil); !errors.Is(err, secret.ErrNotFound) {
			return err
		}
		return nil
	}
	value, err := io.ReadAll(io.LimitReader(stdin, secret.MaxValue+2))
	if err != nil {
		return fmt.Errorf("reading the value: %w", err)
	}
	v := strings.TrimSuffix(strings.TrimSuffix(string(value), "\n"), "\r")
	if v == "" {
		return errors.New("standard input held no value")
	}
	return svc.Put(ctx, scope, o.key, v)
}
