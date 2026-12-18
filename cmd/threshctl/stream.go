package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/steading-ai/thresh/internal/adapters/streamreplay"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/shim/streams"
)

// runStream replays the stream-recovery queue's batches through the
// reactor and prints one JSON line for each message: what it held and
// whether it was replayed. It exits 1 when any message is left in the
// queue.
func runStream(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 || args[0] != "replay" {
		_, _ = fmt.Fprintln(stderr, errUsage)
		return 2
	}
	fs := flag.NewFlagSet("stream replay", flag.ContinueOnError)
	fs.SetOutput(stderr)
	queue := fs.String("queue", defs.StreamRecovery.Name, "the stream-recovery queue, such as thresh-prod-stream-recovery")
	function := fs.String("function", "thresh-"+defs.ReactorStream.Function, "the reactor function, such as thresh-prod-reactor")
	invokeURL := fs.String("invoke-url", "", "a local reactor replica's invoke URL, in place of invoking -function through Lambda")
	dryRun := fs.Bool("dry-run", false, "read each batch's records and replay none")
	if err := fs.Parse(args[1:]); err != nil || fs.NArg() != 0 {
		_, _ = fmt.Fprintln(stderr, errUsage)
		return 2
	}
	if !reachAWS && os.Getenv("AWS_ENDPOINT_URL_SQS") == "" {
		if err := useLocalStack(); err != nil {
			_, _ = fmt.Fprintln(stderr, "threshctl stream replay:", err)
			return 1
		}
	}
	r, err := streamreplay.Open(ctx, *queue, *function)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, "threshctl stream replay:", err)
		return 1
	}
	if *invokeURL != "" {
		r.Invoker = streams.NewPool([]string{*invokeURL})
	} else if !reachAWS && !*dryRun {
		_, _ = fmt.Fprintln(stderr, "threshctl stream replay: a local stack's reactor is reached by -invoke-url, or use -aws")
		return 2
	}
	r.DryRun = *dryRun
	outcomes, err := r.Run(ctx)
	enc := json.NewEncoder(stdout)
	kept := 0
	for _, o := range outcomes {
		_ = enc.Encode(o)
		if !o.Replayed && (!*dryRun || o.Reason != streamreplay.DryRunReason) {
			kept++
		}
	}
	if err != nil {
		_, _ = fmt.Fprintln(stderr, "threshctl stream replay:", err)
		return 1
	}
	if kept > 0 {
		_, _ = fmt.Fprintf(stderr, "threshctl stream replay: %d of %d messages can't be replayed from %s\n", kept, len(outcomes), *queue)
		return 1
	}
	return 0
}
