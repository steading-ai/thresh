package nativecli

import (
	"context"
	"encoding/base64"
	"encoding/json"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("the get_log MCP tool", Label(testsupport.Unit, testsupport.Req(29)), func() {
	// called runs logText over a handler that records the arguments it
	// was called with and answers result, and returns the recorded
	// arguments and the wrapped result's structured content.
	called := func(ctx context.Context, args string, result map[string]any) (map[string]any, map[string]any) {
		GinkgoHelper()
		var seen map[string]any
		next := func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			Expect(json.Unmarshal(req.Params.Arguments, &seen)).To(Succeed())
			out, err := json.Marshal(result)
			Expect(err).NotTo(HaveOccurred())
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: string(out)}}, StructuredContent: json.RawMessage(out)}, nil
		}
		res, err := logText(next)(ctx, &mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{Name: logTool, Arguments: json.RawMessage(args)}})
		Expect(err).NotTo(HaveOccurred())
		var got map[string]any
		Expect(json.Unmarshal(res.StructuredContent.(json.RawMessage), &got)).To(Succeed())
		var text map[string]any
		Expect(json.Unmarshal([]byte(res.Content[0].(*mcp.TextContent).Text), &text)).To(Succeed())
		Expect(text).To(Equal(got), "the text content and the structured content agree")
		return seen, got
	}
	b64 := func(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }

	It("returns the log as UTF-8 text, not base64", func(ctx SpecContext) {
		_, got := called(ctx, `{"job_id":"j1"}`, map[string]any{"content": b64("hello\nwörld\n"), "next_offset": "13", "cursor": "c1"})
		Expect(got).To(Equal(map[string]any{"content": "hello\nwörld\n", "next_offset": "13", "cursor": "c1"}))
	})

	It("reads 64 KiB when the caller sets no max_bytes, and the caller's own otherwise", func(ctx SpecContext) {
		seen, _ := called(ctx, `{"job_id":"j1"}`, map[string]any{"content": b64("x")})
		Expect(seen).To(HaveKeyWithValue("max_bytes", BeNumerically("==", 65536)))
		seen, _ = called(ctx, `{"job_id":"j1","max_bytes":0}`, map[string]any{"content": b64("x")})
		Expect(seen).To(HaveKeyWithValue("max_bytes", BeNumerically("==", 65536)))
		seen, _ = called(ctx, `{"job_id":"j1","max_bytes":10}`, map[string]any{"content": b64("x")})
		Expect(seen).To(HaveKeyWithValue("max_bytes", BeNumerically("==", 10)))
	})

	It("replaces bytes that aren't UTF-8, and says it did", func(ctx SpecContext) {
		_, got := called(ctx, `{"job_id":"j1"}`, map[string]any{"content": b64("a\xffb"), "next_offset": "3", "complete": true})
		Expect(got).To(HaveKeyWithValue("content", "a�b"))
		Expect(got).To(HaveKeyWithValue("replaced", true))
	})

	It("leaves a character cut by the range's end to the next read", func(ctx SpecContext) {
		// "é" is \xc3\xa9; the range ends after its first byte.
		_, got := called(ctx, `{"job_id":"j1"}`, map[string]any{"content": b64("ab\xc3"), "next_offset": "13", "cursor": "c1"})
		Expect(got).To(Equal(map[string]any{"content": "ab", "next_offset": "12"}))
	})

	It("keeps next_offset a number when the API wrote one", func(ctx SpecContext) {
		_, got := called(ctx, `{"job_id":"j1"}`, map[string]any{"content": b64("ab\xc3"), "next_offset": 13})
		Expect(got).To(HaveKeyWithValue("next_offset", BeNumerically("==", 12)))
	})

	It("returns a page of nothing but a cut character as it is, so reading moves on", func(ctx SpecContext) {
		_, got := called(ctx, `{"job_id":"j1","max_bytes":1}`, map[string]any{"content": b64("\xc3"), "next_offset": "11"})
		Expect(got).To(HaveKeyWithValue("next_offset", "11"))
		Expect(got).To(HaveKeyWithValue("replaced", true))
	})

	It("keeps a complete log's last bytes even when they cut a character short", func(ctx SpecContext) {
		_, got := called(ctx, `{"job_id":"j1"}`, map[string]any{"content": b64("ab\xc3"), "next_offset": "13", "complete": true})
		Expect(got).To(HaveKeyWithValue("content", "ab�"))
		Expect(got).To(HaveKeyWithValue("next_offset", "13"))
		Expect(got).To(HaveKeyWithValue("replaced", true))
	})

	It("passes a failed call through as it is", func(ctx SpecContext) {
		failed := &mcp.CallToolResult{IsError: true, Content: []mcp.Content{&mcp.TextContent{Text: `{"reason":"NOT_FOUND"}`}}}
		next := func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) { return failed, nil }
		res, err := logText(next)(ctx, &mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{Name: logTool, Arguments: json.RawMessage(`{"job_id":"j1"}`)}})
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(BeIdenticalTo(failed))
	})

	It("is described as text that is read on from next_offset, with its default size", func() {
		s, err := Server(&Connection{env: func(string) string { return "" }}, "", nil)
		Expect(err).NotTo(HaveOccurred())
		var described struct {
			Tools []struct {
				Name         string          `json:"name"`
				Description  string          `json:"description"`
				InputSchema  json.RawMessage `json:"inputSchema"`
				OutputSchema json.RawMessage `json:"outputSchema"`
			} `json:"tools"`
		}
		Expect(json.Unmarshal(s.Describe(), &described)).To(Succeed())
		var found bool
		for _, t := range described.Tools {
			if t.Name != logTool {
				continue
			}
			found = true
			Expect(t.Description).To(ContainSubstring("UTF-8 text"))
			Expect(t.Description).To(ContainSubstring("next_offset"))
			Expect(string(t.InputSchema)).To(ContainSubstring("0 means 65536"))
			Expect(string(t.OutputSchema)).NotTo(ContainSubstring("base64"))
			Expect(string(t.OutputSchema)).To(ContainSubstring(`"replaced"`))
		}
		Expect(found).To(BeTrue(), "the server offers get_log")
	})
})
