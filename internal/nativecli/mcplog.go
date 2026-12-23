package nativecli

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/steading-ai/workshop/mcpserver"
)

// logTool is the MCP tool of LogService.GetLog. Its result's content is
// the log's bytes, which the generated tool returns as base64; an agent
// reads a log as text, so the server hands it UTF-8.
const logTool = "get_log"

// logToolMaxBytes is the max_bytes get_log reads when the caller sets
// none. The API's own default is 1 MiB, more than a client keeps of one
// tool result; 64 KiB of log is a few thousand lines, and an agent reads
// on with offset.
const logToolMaxBytes = 64 << 10

// logToolDescription replaces the generated description, to say how to
// read a whole log.
const logToolDescription = "GetLog returns a byte range of a job's log as UTF-8 text. Read on with offset set to next_offset until complete."

// logToolMaxBytesDescription replaces max_bytes' description, to give the
// tool's default.
var logToolMaxBytesDescription = fmt.Sprintf("max_bytes is the most bytes to return; 0 means %d, and more than 1,048,576 is clamped to it.", logToolMaxBytes)

// logToolContentDescription replaces content's description in the result.
const logToolContentDescription = "content is the log's text from offset; bytes that aren't UTF-8 are replaced with U+FFFD, and replaced is then true."

// textLog makes t, the generated get_log tool, read logToolMaxBytes by
// default and return the log as text, and describes both.
func textLog(t mcpserver.Tool) (mcpserver.Tool, error) {
	def := *t.Def
	def.Description = logToolDescription
	in, err := setProperties(def.InputSchema, map[string]any{
		"max_bytes": map[string]any{"description": logToolMaxBytesDescription, "type": "integer"},
	})
	if err != nil {
		return t, fmt.Errorf("%s: input schema: %w", logTool, err)
	}
	out, err := setProperties(def.OutputSchema, map[string]any{
		"content":  map[string]any{"description": logToolContentDescription, "type": "string"},
		"replaced": map[string]any{"description": "replaced is true when content replaced bytes that aren't UTF-8.", "type": "boolean"},
	})
	if err != nil {
		return t, fmt.Errorf("%s: result schema: %w", logTool, err)
	}
	def.InputSchema, def.OutputSchema = in, out
	return mcpserver.Tool{Def: &def, Handler: logText(t.Handler)}, nil
}

// setProperties returns the JSON Schema schema with each of props in its
// properties, in place of any it had.
func setProperties(schema any, props map[string]any) (json.RawMessage, error) {
	raw, err := json.Marshal(schema)
	if err != nil {
		return nil, err
	}
	var s map[string]any
	if err := json.Unmarshal(raw, &s); err != nil {
		return nil, err
	}
	have, ok := s["properties"].(map[string]any)
	if !ok {
		return nil, fmt.Errorf("schema has no properties")
	}
	for k, v := range props {
		have[k] = v
	}
	return json.Marshal(s)
}

// logText wraps next, the generated get_log handler, so that a call
// without max_bytes reads logToolMaxBytes and a result carries its
// content as text.
func logText(next mcp.ToolHandler) mcp.ToolHandler {
	return func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		req, err := withDefaultMaxBytes(req)
		if err != nil {
			// Arguments that aren't an object: the generated handler
			// refuses them with its own reason.
			return next(ctx, req)
		}
		res, err := next(ctx, req)
		if err != nil || res == nil || res.IsError {
			return res, err
		}
		return asText(res)
	}
}

// withDefaultMaxBytes returns req with max_bytes set to logToolMaxBytes
// when its arguments leave it unset or 0.
func withDefaultMaxBytes(req *mcp.CallToolRequest) (*mcp.CallToolRequest, error) {
	args := map[string]any{}
	if raw := req.Params.Arguments; len(raw) > 0 && string(raw) != "null" {
		if err := json.Unmarshal(raw, &args); err != nil {
			return req, err
		}
	}
	if n, ok := args["max_bytes"].(float64); ok && n != 0 {
		return req, nil
	}
	args["max_bytes"] = logToolMaxBytes
	raw, err := json.Marshal(args)
	if err != nil {
		return req, err
	}
	params := *req.Params
	params.Arguments = raw
	out := *req
	out.Params = &params
	return &out, nil
}

// partialRune returns how many bytes at b's end begin a UTF-8 character
// that b cuts short, or 0.
func partialRune(b []byte) int {
	for n := 1; n < utf8.UTFMax && n <= len(b); n++ {
		c := b[len(b)-n]
		if !utf8.RuneStart(c) {
			continue
		}
		if !utf8.FullRune(b[len(b)-n:]) {
			return n
		}
		return 0
	}
	return 0
}

// hasGaps reports whether raw, a result's gaps, lists any.
func hasGaps(raw json.RawMessage) bool {
	var gaps []json.RawMessage
	return json.Unmarshal(raw, &gaps) == nil && len(gaps) > 0
}

// sameKind writes n as raw was written: a JSON string or a number.
func sameKind(raw json.RawMessage, n int64) json.RawMessage {
	if strings.HasPrefix(string(raw), `"`) {
		return json.RawMessage(fmt.Sprintf(`"%d"`, n))
	}
	return json.RawMessage(fmt.Sprint(n))
}

// offsetOf reads an int64 the codec wrote as a JSON string or number.
func offsetOf(raw json.RawMessage) (int64, error) {
	var n json.Number
	s := strings.Trim(string(raw), `"`)
	n = json.Number(s)
	return n.Int64()
}

// asText returns res with its content decoded from base64 into UTF-8 text.
func asText(res *mcp.CallToolResult) (*mcp.CallToolResult, error) {
	raw, err := json.Marshal(res.StructuredContent)
	if err != nil {
		return nil, err
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil {
		return nil, err
	}
	if enc, ok := obj["content"]; ok {
		var b64 string
		if err := json.Unmarshal(enc, &b64); err != nil {
			return nil, fmt.Errorf("%s: content: %w", logTool, err)
		}
		b, err := base64.StdEncoding.DecodeString(b64)
		if err != nil {
			return nil, fmt.Errorf("%s: content: %w", logTool, err)
		}
		if cut := partialRune(b); cut > 0 && cut < len(b) && string(obj["complete"]) != "true" && !hasGaps(obj["gaps"]) {
			// The range ends inside a character: leave its first bytes to
			// the next read, so a page break never reads as invalid. A
			// complete log's last bytes have no next read, so they stay,
			// and with gaps next_offset isn't content's end plus offset. A
			// page of nothing but the cut character stays too, so a read
			// always moves on.
			next, err := offsetOf(obj["next_offset"])
			if err != nil {
				return nil, fmt.Errorf("%s: next_offset: %w", logTool, err)
			}
			b = b[:len(b)-cut]
			obj["next_offset"] = sameKind(obj["next_offset"], next-int64(cut))
			// cursor names the old next_offset's position, which is now
			// past the content.
			delete(obj, "cursor")
		}
		text := string(b)
		if !utf8.ValidString(text) {
			text = strings.ToValidUTF8(text, "�")
			obj["replaced"] = json.RawMessage("true")
		}
		if obj["content"], err = json.Marshal(text); err != nil {
			return nil, err
		}
	}
	out, err := json.Marshal(obj)
	if err != nil {
		return nil, err
	}
	return &mcp.CallToolResult{
		Content:           []mcp.Content{&mcp.TextContent{Text: string(out)}},
		StructuredContent: json.RawMessage(out),
	}, nil
}
