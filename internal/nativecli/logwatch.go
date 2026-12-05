package nativecli

import (
	"context"
	"errors"
	"io"
	"os"
	"os/signal"

	"github.com/spf13/cobra"
	"github.com/steading-ai/workshop/cli"
	"google.golang.org/protobuf/proto"

	threshv1 "github.com/steading-ai/thresh/gen/thresh/v1"
	"github.com/steading-ai/thresh/gen/thresh/v1/threshv1connect"
)

// logWatch replaces the generated "log watch", which prints each message of
// one WatchLog stream as a JSON line and stops when the stream does. A
// stream also ends at the API's maximum duration (docs/api.md), before the
// job does, and a person at a terminal wants the log itself. This command
// follows the log to the job's end, resuming each stream from the last
// cursor, and writes the log's raw bytes in text mode, or each message as
// a JSON line, as the generated command does, in JSON mode.
func logWatch(conn *Connection) *cobra.Command {
	var after string
	cmd := &cobra.Command{
		Use:   "watch <job-id>",
		Short: "Follow a job's log until the job ends",
		Long: "Follow a job's log from a cursor, or its start, until the job has ended and every byte is written. " +
			"In text mode, the default on a terminal, it writes the log's bytes; in JSON mode, each WatchLogResponse as one line.",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt)
			defer stop()
			err := followLog(ctx, logClient{threshv1connect.NewLogServiceClient(conn.Client())}, cli.PrinterFrom(cmd), args[0], after)
			if ctx.Err() != nil {
				// Interrupted: the caller stopped following, which isn't a failure.
				return nil
			}
			return err
		},
	}
	cmd.Flags().StringVar(&after, "after", "", "resume just after this cursor, from a WatchLogResponse or GetLogResponse; empty starts from the log's first byte")
	return cmd
}

// logReader is the part of LogService that followLog reads.
type logReader interface {
	GetLog(context.Context, *threshv1.GetLogRequest) (*threshv1.GetLogResponse, error)
	WatchLog(context.Context, *threshv1.WatchLogRequest) (logStream, error)
}

// logStream is one WatchLog stream.
type logStream interface {
	Receive() (*threshv1.WatchLogResponse, error)
	Close() error
}

// logClient is the generated client as a logReader.
type logClient struct {
	threshv1connect.LogServiceClient
}

func (c logClient) WatchLog(ctx context.Context, req *threshv1.WatchLogRequest) (logStream, error) {
	st, err := c.LogServiceClient.WatchLog(ctx, req)
	if err != nil {
		return nil, err
	}
	return st, nil
}

// followLog writes job's log from after to p until the log is complete.
func followLog(ctx context.Context, logs logReader, p *cli.Printer, job, after string) error {
	raw := p.Mode() == cli.Text
	write := func(m proto.Message, content []byte) error {
		if raw {
			if len(content) == 0 {
				return nil
			}
			return p.Write(content)
		}
		return p.PrintLine(m)
	}
	var next int64
	for {
		st, err := logs.WatchLog(ctx, &threshv1.WatchLogRequest{JobId: job, After: after})
		if err != nil {
			return err
		}
		for {
			m, err := st.Receive()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				_ = st.Close()
				return err
			}
			if err := write(m, m.GetContent()); err != nil {
				_ = st.Close()
				return err
			}
			if len(m.GetContent()) > 0 {
				next = m.GetOffset() + int64(len(m.GetContent()))
			}
		}
		if err := st.Close(); err != nil {
			return err
		}
		// The stream ended: either the log is complete, or the stream
		// reached its maximum duration first. GetLog says which, and its
		// cursor, just after the bytes it returns, is where the next
		// stream resumes.
		res, err := logs.GetLog(ctx, &threshv1.GetLogRequest{JobId: job, Offset: next})
		if err != nil {
			return err
		}
		if len(res.GetContent()) > 0 {
			if err := write(&threshv1.WatchLogResponse{Cursor: res.GetCursor(), Offset: next, Content: res.GetContent()}, res.GetContent()); err != nil {
				return err
			}
		}
		next, after = res.GetNextOffset(), res.GetCursor()
		if res.GetComplete() {
			return nil
		}
	}
}
