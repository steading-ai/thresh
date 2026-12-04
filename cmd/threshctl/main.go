// Command threshctl is the operator and development command line.
//
//	threshctl seed [-image ref] [-table name] file
//
// seed brings the operator configuration in the table into line with a
// YAML file (internal/domain/config, File), creating and updating but
// never removing. It reaches the table the AWS SDK's environment names;
// with no AWS_ENDPOINT_URL_DYNAMODB set, it uses the checkout's current
// local stack.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"

	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
)

func main() { os.Exit(interruptible()) }

func interruptible() int {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	return run(ctx, os.Args[1:], os.Stdout, os.Stderr)
}

// errUsage is a command line threshctl can't act on.
var errUsage = errors.New("usage: threshctl seed [-image ref] [-table name] file")

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 || args[0] != "seed" {
		_, _ = fmt.Fprintln(stderr, errUsage)
		return 2
	}
	opts, err := parseSeed(args[1:], stderr)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, "threshctl:", err)
		return 2
	}
	if err := seed(ctx, opts); err != nil {
		_, _ = fmt.Fprintln(stderr, "threshctl seed:", err)
		return 1
	}
	_, _ = fmt.Fprintf(stdout, "threshctl seed: %s matches %s\n", opts.table, opts.file)
	return 0
}

type seedOptions struct {
	file, image, table string
}

func parseSeed(args []string, stderr io.Writer) (seedOptions, error) {
	fs := flag.NewFlagSet("seed", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var o seedOptions
	fs.StringVar(&o.image, "image", "", "replace the image of every queue on the default backend with this one")
	fs.StringVar(&o.table, "table", defs.Thresh.Name, "the table to seed")
	if err := fs.Parse(args); err != nil {
		return o, err
	}
	if fs.NArg() != 1 {
		return o, errUsage
	}
	o.file = fs.Arg(0)
	return o, nil
}

func seed(ctx context.Context, o seedOptions) error {
	f, err := config.Load(o.file)
	if err != nil {
		return err
	}
	if o.image = strings.TrimSpace(o.image); o.image != "" {
		f = f.WithImage(o.image)
	}
	if os.Getenv("AWS_ENDPOINT_URL_DYNAMODB") == "" {
		if err := useLocalStack(); err != nil {
			return err
		}
	}
	table, err := store.Open(ctx, store.Options{Table: o.table})
	if err != nil {
		return err
	}
	return (&config.Service{Store: items.Config{Table: table}}).Seed(ctx, f)
}

// useLocalStack points the AWS SDK's environment at the checkout's current
// local stack.
func useLocalStack() error {
	root, err := devstack.Root()
	if err != nil {
		return err
	}
	project := os.Getenv("THRESH_PROJECT")
	if project == "" {
		if project, err = devstack.Current(root); err != nil {
			return fmt.Errorf("no AWS_ENDPOINT_URL_DYNAMODB, THRESH_PROJECT or current stack: %w", err)
		}
	}
	e, err := devstack.Load(root, project)
	if err != nil {
		return err
	}
	for _, kv := range e.Env() {
		k, v, _ := strings.Cut(kv, "=")
		if err := os.Setenv(k, v); err != nil {
			return err
		}
	}
	return nil
}
