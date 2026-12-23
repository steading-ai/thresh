package nativecli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/steading-ai/workshop/mcpserver"

	threshv1 "github.com/steading-ai/thresh/gen/thresh/v1"
)

// watchTool is the MCP tool of LogService.WatchLog. The generated tool
// returns as soon as no message arrives for a couple of seconds, so a call
// on a job that hasn't started returns no messages; the server says why.
const watchTool = "watch_log"

// watchToolDescription replaces the generated description, to say that a
// call returns without bytes and how to go on.
const watchToolDescription = "WatchLog returns a job's log as it is written, from the cursor after. It returns within a few seconds when no log bytes arrive, with waiting saying why; call it again with after set to the result's cursor."

// getJob reads one job.
type getJob func(context.Context, *threshv1.GetJobRequest) (*threshv1.GetJobResponse, error)

// logComplete reports whether a job's log is complete from the cursor
// after: no byte past it will ever be written.
type logComplete func(ctx context.Context, jobID, after string) bool

// completeProbe is how long probeComplete waits for WatchLog to end.
const completeProbe = 3 * time.Second

// probeComplete is a logComplete that follows the log from after with
// watch, which ends a stream only once the log is complete: it reports
// true when the stream ends within completeProbe having sent no bytes.
// The generated tool's result can't tell that end from its own idle limit.
func probeComplete(watch func(context.Context, *threshv1.WatchLogRequest) (logStream, error)) logComplete {
	return func(ctx context.Context, jobID, after string) bool {
		ctx, cancel := context.WithTimeout(ctx, completeProbe)
		defer cancel()
		st, err := watch(ctx, &threshv1.WatchLogRequest{JobId: jobID, After: after})
		if err != nil {
			return false
		}
		defer func() { _ = st.Close() }()
		for {
			m, err := st.Receive()
			if errors.Is(err, io.EOF) {
				return true
			}
			if err != nil || len(m.GetContent()) > 0 {
				return false
			}
		}
	}
}

// waitingWatch makes t, the generated watch_log tool, say in waiting why a
// call returned no log bytes, reading the job with jobs and asking complete
// whether an ended job's log has more, and describes it.
func waitingWatch(t mcpserver.Tool, jobs getJob, complete logComplete) (mcpserver.Tool, error) {
	def := *t.Def
	def.Description = watchToolDescription
	out, err := setProperties(def.OutputSchema, map[string]any{
		"cursor":  map[string]any{"description": "cursor is the last message's cursor, or with no messages the call's after; pass it as after to continue.", "type": "string"},
		"waiting": map[string]any{"description": "waiting, present when no message carried log bytes, gives the job's state and what to do next.", "type": "string"},
	})
	if err != nil {
		return t, fmt.Errorf("%s: result schema: %w", watchTool, err)
	}
	def.OutputSchema = out
	return mcpserver.Tool{Def: &def, Handler: watchWaiting(t.Handler, jobs, complete)}, nil
}

// watchWaiting wraps next, the generated watch_log handler, so that a
// result in which no message carries log bytes keeps the call's after as
// its cursor and says, in waiting, what state the job is in, and for an
// ended job whether its log is complete. A result with log bytes, a failed
// call, or a job it can't read passes through as it is.
func watchWaiting(next mcp.ToolHandler, jobs getJob, complete logComplete) mcp.ToolHandler {
	return func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		res, err := next(ctx, req)
		if err != nil || res == nil || res.IsError {
			return res, err
		}
		var args struct {
			JobID string `json:"job_id"`
			After string `json:"after"`
		}
		if json.Unmarshal(req.Params.Arguments, &args) != nil || args.JobID == "" {
			return res, nil
		}
		raw, err := json.Marshal(res.StructuredContent)
		if err != nil {
			return res, nil
		}
		var obj map[string]json.RawMessage
		var result struct {
			Messages []struct {
				Content string `json:"content"`
			} `json:"messages"`
			Cursor string `json:"cursor"`
		}
		if json.Unmarshal(raw, &obj) != nil || json.Unmarshal(raw, &result) != nil {
			return res, nil
		}
		for _, m := range result.Messages {
			if m.Content != "" {
				return res, nil
			}
		}
		got, err := jobs(ctx, &threshv1.GetJobRequest{JobId: args.JobID})
		if err != nil {
			return res, nil
		}
		cursor := result.Cursor
		if cursor == "" {
			cursor = args.After
			obj["cursor"], _ = json.Marshal(cursor)
		}
		j := got.GetJob()
		ended := j.GetFinishedAt() != nil && complete(ctx, args.JobID, cursor)
		obj["waiting"], _ = json.Marshal(waitingFor(args.JobID, j, ended))
		out, err := json.Marshal(obj)
		if err != nil {
			return res, nil
		}
		return &mcp.CallToolResult{
			Content:           []mcp.Content{&mcp.TextContent{Text: string(out)}},
			StructuredContent: json.RawMessage(out),
		}, nil
	}
}

// waitingFor says why job j's log sent no bytes, and what to do next;
// complete is whether its log has no more to send.
func waitingFor(id string, j *threshv1.Job, complete bool) string {
	state := jobState(j)
	switch {
	case complete:
		return fmt.Sprintf("job %s is %s; its log has no more to send", id, state)
	case j.GetFinishedAt() != nil:
		return fmt.Sprintf("job %s is %s, and its log may still get bytes; call watch_log again with after set to cursor", id, state)
	case j.GetStartedAt() == nil:
		return fmt.Sprintf("job %s is %s and hasn't started; call watch_log again with after set to cursor", id, state)
	default:
		return fmt.Sprintf("job %s is %s and wrote no log bytes in the last few seconds; call watch_log again with after set to cursor", id, state)
	}
}
