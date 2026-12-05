// Command nativedocs writes docs/cli.md and docs/mcp.md from the thresh
// binary's command tree and MCP tools (internal/nativecli). devtool.toml
// runs it as a generator, so check-generated fails when they are stale.
//
//	go run ./internal/tools/nativedocs
package main

import (
	"cmp"
	"fmt"
	"os"
	"path/filepath"

	"github.com/steading-ai/thresh/internal/nativecli"
)

func main() {
	if err := write(); err != nil {
		fmt.Fprintln(os.Stderr, "nativedocs:", err)
		os.Exit(1)
	}
}

func write() error {
	// go tool devtool generate names the repository root in DEVTOOL_ROOT,
	// which is the copy check-generated generates into.
	root := cmp.Or(os.Getenv("DEVTOOL_ROOT"), ".")
	for name, render := range map[string]func() ([]byte, error){
		"docs/cli.md": nativecli.CLIMarkdown,
		"docs/mcp.md": nativecli.MCPMarkdown,
	} {
		data, err := render()
		if err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		if err := os.WriteFile(filepath.Join(root, name), data, 0o644); err != nil {
			return err
		}
	}
	return nil
}
