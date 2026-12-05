// Command thresh-aws-identity prints the ARN of the AWS identity a job's
// AWS SDK resolves, as aws sts get-caller-identity does, so a job can
// check the workload identity its queue gives it (docs/security.md
// "Workload identity"). It exits 3 when there are no credentials. The
// agent image carries it.
//
// With -session it also writes the session's credentials to a file, mode
// 0600: it is for the e2e spec that checks where they end up
// (test/e2e/workload_test.go). It never prints them.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/steading-ai/thresh/internal/adapters/workload"
)

// exitNoCredentials is the exit status when there are no credentials.
const exitNoCredentials = 3

func main() {
	os.Exit(run(context.Background(), os.Args[1:], os.Stdout, os.Stderr))
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("thresh-aws-identity", flag.ContinueOnError)
	fs.SetOutput(stderr)
	session := fs.String("session", "", "also write the session's credentials as JSON to this file")
	if err := fs.Parse(args); err != nil || fs.NArg() != 0 {
		return 2
	}
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	id, err := workload.WhoAmI(ctx)
	if errors.Is(err, workload.ErrNoCredentials) {
		// The cause names the provider that failed and why, never a
		// credential.
		_, _ = fmt.Fprintln(stderr, "thresh-aws-identity:", err)
		return exitNoCredentials
	}
	if err != nil {
		_, _ = fmt.Fprintln(stderr, "thresh-aws-identity:", err)
		return 1
	}
	if *session != "" {
		b, err := json.Marshal(id.Session)
		if err == nil {
			err = os.WriteFile(*session, b, 0o600)
		}
		if err != nil {
			_, _ = fmt.Fprintln(stderr, "thresh-aws-identity: write the session:", err)
			return 1
		}
	}
	_, _ = fmt.Fprintln(stdout, id.ARN)
	return 0
}
