// Command threshctl is the operator and development command line.
//
//	threshctl [-aws] seed [-image ref] [-table name] file
//	threshctl [-aws] dump [-table name]
//	threshctl [-aws] secret put (-cluster name | -pipeline slug) [-table name] key < value
//	threshctl [-aws] secret delete (-cluster name | -pipeline slug) [-table name] key
//	threshctl [-aws] capacity [-audit | -watch interval] [-table name]
//	threshctl [-aws] token [-scopes s] [-description d] [-pipeline slug ...] [-table name]
//	threshctl [-aws] stream replay [-dry-run] [-queue name] [-function name | -invoke-url url]
//
// seed brings the operator configuration in the table into line with a
// YAML file (internal/domain/config, File), creating and updating but
// never removing.
//
// secret put stores standard input as the secret key of a cluster or a
// pipeline, without one trailing newline or CRLF, replacing any value it had;
// secret delete removes it (internal/domain/secret). A cluster is named by
// its name and a pipeline by its slug, as the configuration file names
// them.
//
// capacity prints the stored capacity counters as one JSON object; with
// -audit it recounts them from the environments and jobs and fails when
// any that no write moved during the audit has drifted
// (internal/domain/capacity, Audit); with -watch it
// prints every counter with its limit, one JSON line each interval, until
// interrupted.
//
// dump writes every item of the table, one JSON object a line.
//
// token issues a native API token into the table and prints its bearer
// once: a deployment's first operator token (docs/deployment.md).
//
// stream replay reads the batches the reactor's event-source mapping gave
// up on from the stream-recovery queue, reads each batch's records back
// from the table's stream, and invokes the reactor with those its filter
// passes, as the mapping would have (internal/adapters/streamreplay). It
// deletes a message once the reactor has handled every record of its
// batch, prints one JSON line a message, and exits 1 if any is left in
// the queue: one whose records the stream no longer holds, past its 24
// hours, or that the reactor failed again. With -dry-run it reads the
// records and invokes nothing. A deployment's queue and function are
// named after it, such as thresh-prod-stream-recovery and
// thresh-prod-reactor.
//
// Each reaches the table and Parameter Store the AWS SDK's environment
// names. With no AWS_ENDPOINT_URL_DYNAMODB set, it uses the checkout's
// current local stack, unless -aws says to reach AWS with the SDK's
// credentials and Region.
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
	return run(ctx, os.Args[1:], os.Stdin, os.Stdout, os.Stderr)
}

// errUsage is a command line threshctl can't act on.
var errUsage = errors.New("usage: threshctl [-aws] seed [-image ref] [-table name] file\n" +
	"       threshctl [-aws] dump [-table name]\n" +
	"       threshctl [-aws] secret put (-cluster name | -pipeline slug) [-table name] key < value\n" +
	"       threshctl [-aws] secret delete (-cluster name | -pipeline slug) [-table name] key\n" +
	"       threshctl [-aws] capacity [-audit | -watch interval] [-table name]\n" +
	"       threshctl [-aws] token [-scopes read|submit|operate] [-description d] [-pipeline slug ...] [-table name]\n" +
	"       threshctl [-aws] stream replay [-dry-run] [-queue name] [-function name | -invoke-url url]")

// reachAWS is whether the command line began with -aws: each command then
// opens the table through the AWS SDK's own configuration, never a local
// stack.
var reachAWS bool

func run(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	reachAWS = len(args) > 0 && args[0] == "-aws"
	if reachAWS {
		args = args[1:]
	}
	if len(args) > 0 && args[0] == "token" {
		return runToken(ctx, args[1:], stdout, stderr)
	}
	if len(args) > 0 && args[0] == "secret" {
		return runSecret(ctx, args[1:], stdin, stdout, stderr)
	}
	if len(args) > 0 && args[0] == "capacity" {
		return runCapacity(ctx, args[1:], stdout, stderr)
	}
	if len(args) > 0 && args[0] == "stream" {
		return runStream(ctx, args[1:], stdout, stderr)
	}
	if len(args) > 0 && args[0] == "dump" {
		return runDump(ctx, args[1:], stdout, stderr)
	}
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
	table, err := openTable(ctx, o.table)
	if err != nil {
		return err
	}
	return (&config.Service{Store: items.Config{Table: table}}).Seed(ctx, f)
}

// openTable opens table, through the checkout's current local stack when
// the environment names no DynamoDB endpoint and the command line no -aws.
func openTable(ctx context.Context, table string) (*store.Table, error) {
	if !reachAWS && os.Getenv("AWS_ENDPOINT_URL_DYNAMODB") == "" {
		if err := useLocalStack(); err != nil {
			return nil, err
		}
	}
	return store.Open(ctx, store.Options{Table: table})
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

// runDump writes every item of the table to stdout, one JSON object a
// line.
func runDump(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("dump", flag.ContinueOnError)
	fs.SetOutput(stderr)
	table := fs.String("table", defs.Thresh.Name, "the table to dump")
	if err := fs.Parse(args); err != nil || fs.NArg() != 0 {
		_, _ = fmt.Fprintln(stderr, errUsage)
		return 2
	}
	t, err := openTable(ctx, *table)
	if err == nil {
		err = t.Dump(ctx, stdout)
	}
	if err != nil {
		_, _ = fmt.Fprintln(stderr, "threshctl dump:", err)
		return 1
	}
	return 0
}
