package nativecli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/spf13/cobra"
	"github.com/steading-ai/workshop/cli"

	threshv1 "github.com/steading-ai/thresh/gen/thresh/v1"
	"github.com/steading-ai/thresh/gen/thresh/v1/threshv1connect"
)

// logWatch replaces the generated "log watch", which prints one WatchLog
// stream's messages and stops when that stream ends. This command follows
// the log until the job has ended and every byte is written, and in text
// mode writes the log's bytes rather than JSON lines.
func logWatch(conn *Connection) *cobra.Command {
	return logWatchWith(func() logReader {
		return logClient{threshv1connect.NewLogServiceClient(conn.Client()), threshv1connect.NewJobServiceClient(conn.Client())}
	}, pause)
}

// logWatchWith is logWatch reading through the logReader reader returns,
// and waiting with wait between cycles that write nothing.
func logWatchWith(reader func() logReader, wait func(ctx context.Context, idle int) error) *cobra.Command {
	var offset int64
	cmd := &cobra.Command{
		Use:   "watch <job-id>",
		Short: "Follow a job's log until the job ends",
		Long: "Follow a job's log from a byte offset, or its start, until the job has ended and every byte is written. " +
			"In text mode, the default on a terminal, it writes the log's bytes; in JSON mode, each piece as a WatchLogResponse on one line. " +
			"Until the log has its first byte, the job's state is reported on stderr while it hasn't started, and again when the state changes. " +
			"A range of the log that no uploaded chunk covers is reported on stderr and skipped. " +
			"A call or stream that breaks off, such as on a dropped connection, is reported on stderr and resumed from the byte reached; it fails after 5 in a row with nothing written between them, and at once on a refusal. " +
			"An interrupt stops it with status 0.",
		Args: func(_ *cobra.Command, args []string) error {
			if len(args) != 1 {
				return fmt.Errorf("takes one job ID, not %d arguments", len(args))
			}
			if offset < 0 {
				return fmt.Errorf("--offset is a byte offset, 0 or more, not %d", offset)
			}
			return nil
		},
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, stop := signal.NotifyContext(cmd.Context(), interrupts...)
			defer stop()
			f := &follower{logs: reader(), p: cli.PrinterFrom(cmd), stderr: cmd.ErrOrStderr(), job: args[0], wait: wait}
			err := f.follow(ctx, offset)
			if ctx.Err() != nil && cmd.Context().Err() == nil {
				// Interrupted: the caller stopped following, which isn't a failure.
				return nil
			}
			return err
		},
	}
	cmd.Flags().Int64Var(&offset, "offset", 0, "the byte offset to start from, such as a WatchLogResponse's offset plus its content's length; 0 starts from the log's first byte")
	return cmd
}

// interrupts are the signals that stop log watch with status 0.
var interrupts = []os.Signal{os.Interrupt}

// logReader is the part of LogService that a follower reads, and
// JobService's GetJob, which says why a log has no bytes yet.
type logReader interface {
	GetLog(context.Context, *threshv1.GetLogRequest) (*threshv1.GetLogResponse, error)
	WatchLog(context.Context, *threshv1.WatchLogRequest) (logStream, error)
	GetJob(context.Context, *threshv1.GetJobRequest) (*threshv1.GetJobResponse, error)
}

// logStream is one WatchLog stream.
type logStream interface {
	Receive() (*threshv1.WatchLogResponse, error)
	Close() error
}

// logClient is the generated clients as a logReader.
type logClient struct {
	threshv1connect.LogServiceClient
	jobs threshv1connect.JobServiceClient
}

func (c logClient) GetJob(ctx context.Context, req *threshv1.GetJobRequest) (*threshv1.GetJobResponse, error) {
	return c.jobs.GetJob(ctx, req)
}

func (c logClient) WatchLog(ctx context.Context, req *threshv1.WatchLogRequest) (logStream, error) {
	st, err := c.LogServiceClient.WatchLog(ctx, req)
	if err != nil {
		return nil, err
	}
	return st, nil
}

// maxPause is the longest a follower waits between cycles that wrote
// nothing.
const maxPause = 5 * time.Second

// pause waits before the idle-th consecutive cycle that wrote nothing: a
// second, doubling to maxPause.
func pause(ctx context.Context, idle int) error {
	d := min(time.Second<<min(idle-1, 3), maxPause)
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// follower writes one job's log to a Printer.
type follower struct {
	logs   logReader
	p      *cli.Printer
	stderr io.Writer
	job    string
	// wait pauses before a cycle that follows idle cycles in a row that
	// wrote nothing.
	wait func(ctx context.Context, idle int) error
	// unreported is set once the job has started, the log has a byte, or
	// the token may not read the job, after which the follower no longer
	// reads the job.
	unreported bool
	// reported is the state last reported of a job that hasn't started.
	reported string
}

// maxBreaks is how many calls or streams in a row may break off with
// nothing written between them before a follower gives up.
const maxBreaks = 5

// follow writes the log from offset until it is complete. Each cycle reads
// what is already written with GetLog, which says whether the log is
// complete and where its bytes end, then follows WatchLog from GetLog's
// cursor until that stream ends. A cycle whose call or stream breaks off
// starts again from the byte it reached.
func (f *follower) follow(ctx context.Context, offset int64) error {
	idle, breaks := 0, 0
	for {
		start := offset
		err := f.cycle(ctx, &offset)
		if errors.Is(err, errComplete) {
			return nil
		}
		if offset > start {
			idle, breaks = 0, 0
		}
		if err != nil {
			if !broken(ctx, err) {
				return err
			}
			if breaks++; breaks >= maxBreaks {
				return err
			}
			if _, werr := fmt.Fprintf(f.stderr, "thresh: job %s's log broke off at byte %d (%v); resuming\n", f.job, offset, err); werr != nil {
				return werr
			}
		}
		if offset > start {
			continue
		}
		idle++
		if err := f.wait(ctx, idle); err != nil {
			return err
		}
	}
}

// errComplete ends a cycle that read the end of a complete log.
var errComplete = errors.New("log complete")

// cycle reads with GetLog from *offset, then follows WatchLog, moving
// *offset past each byte written.
func (f *follower) cycle(ctx context.Context, offset *int64) error {
	res, err := f.logs.GetLog(ctx, &threshv1.GetLogRequest{JobId: f.job, Offset: *offset})
	if err != nil {
		return err
	}
	if err := f.read(*offset, res); err != nil {
		return err
	}
	*offset = res.GetNextOffset()
	if res.GetComplete() {
		return errComplete
	}
	if err := f.report(ctx, *offset); err != nil {
		return err
	}
	*offset, err = f.watch(ctx, res.GetCursor(), *offset)
	return err
}

// broken reports whether err broke a call or stream off, as a dropped
// connection does, rather than refusing it, so the follower may resume.
func broken(ctx context.Context, err error) bool {
	if ctx.Err() != nil || errors.As(err, new(writeError)) {
		return false
	}
	switch connect.CodeOf(err) {
	case connect.CodeUnauthenticated, connect.CodePermissionDenied, connect.CodeNotFound, connect.CodeInvalidArgument,
		connect.CodeFailedPrecondition, connect.CodeOutOfRange, connect.CodeUnimplemented, connect.CodeResourceExhausted:
		return false
	}
	return true
}

// read writes the bytes GetLog returned from offset, reporting each gap.
// Content skips the gaps, so each run of bytes between them is written as
// a piece of its own, at its own offset.
func (f *follower) read(offset int64, res *threshv1.GetLogResponse) error {
	content := res.GetContent()
	at := offset
	write := func(n int64) error {
		if n <= 0 {
			return nil
		}
		piece := &threshv1.WatchLogResponse{Offset: at, Content: content[:n]}
		content = content[n:]
		at += n
		return f.write(piece)
	}
	for _, g := range res.GetGaps() {
		if err := write(min(g.GetOffset()-at, int64(len(content)))); err != nil {
			return err
		}
		if _, err := fmt.Fprintf(f.stderr, "thresh: job %s's log has no bytes %d to %d: no uploaded chunk covers them\n", f.job, g.GetOffset(), g.GetOffset()+g.GetSize()-1); err != nil {
			return writeError{err}
		}
		at = g.GetOffset() + g.GetSize()
	}
	return write(int64(len(content)))
}

// watch writes one WatchLog stream from after, and returns the offset just
// past the last byte written, or offset when the stream wrote none.
func (f *follower) watch(ctx context.Context, after string, offset int64) (int64, error) {
	st, err := f.logs.WatchLog(ctx, &threshv1.WatchLogRequest{JobId: f.job, After: after})
	if err != nil {
		return offset, err
	}
	for {
		m, err := st.Receive()
		if errors.Is(err, io.EOF) {
			return offset, st.Close()
		}
		if err != nil {
			_ = st.Close()
			return offset, err
		}
		if len(m.GetContent()) == 0 {
			// A heartbeat, sent while the log has no new bytes.
			if err := f.report(ctx, offset); err != nil {
				_ = st.Close()
				return offset, err
			}
			continue
		}
		if err := f.write(m); err != nil {
			_ = st.Close()
			return offset, err
		}
		offset = m.GetOffset() + int64(len(m.GetContent()))
	}
}

// report writes on stderr the state of a job whose log has no bytes and
// that hasn't started, when it differs from the state last reported. Once
// the log has a byte or the job has started, it reads the job no more,
// nor once GetJob is refused as PermissionDenied or NotFound. Any other
// failure to read the job leaves the report to the next call.
func (f *follower) report(ctx context.Context, offset int64) error {
	if f.unreported || offset > 0 {
		f.unreported = true
		return nil
	}
	res, err := f.logs.GetJob(ctx, &threshv1.GetJobRequest{JobId: f.job})
	if err != nil {
		switch connect.CodeOf(err) {
		case connect.CodePermissionDenied, connect.CodeNotFound:
			f.unreported = true
		}
		return nil
	}
	j := res.GetJob()
	if j.GetStartedAt() != nil || j.GetFinishedAt() != nil {
		f.unreported = true
		return nil
	}
	state := jobState(j)
	if state == f.reported {
		return nil
	}
	f.reported = state
	if _, err := fmt.Fprintf(f.stderr, "thresh: job %s is %s; waiting for it to start\n", f.job, state); err != nil {
		return writeError{err}
	}
	return nil
}

// jobState names j's state as an operator reads it, such as
// "provisioning", with the reason it waits when it gives one.
func jobState(j *threshv1.Job) string {
	s := strings.ToLower(strings.TrimPrefix(j.GetState().String(), "JOB_STATE_"))
	if r := j.GetWaitReason(); r != "" {
		s += " (" + r + ")"
	}
	return s
}

// write writes one piece: its bytes in text mode, or the message as a JSON
// line.
func (f *follower) write(m *threshv1.WatchLogResponse) error {
	var err error
	if f.p.Mode() == cli.Text {
		err = f.p.Write(m.GetContent())
	} else {
		err = f.p.PrintLine(m)
	}
	if err != nil {
		return writeError{err}
	}
	return nil
}

// writeError is a failure to write the log out, which resuming can't mend.
type writeError struct{ error }

func (e writeError) Unwrap() error { return e.error }
