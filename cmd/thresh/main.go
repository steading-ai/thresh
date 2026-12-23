// Command thresh is Thresh's native command line and MCP server: every
// command and tool is generated from the native API's surface tables
// (docs/cli.md, docs/mcp.md).
package main

import (
	"os"

	"github.com/spf13/cobra"
	"github.com/steading-ai/workshop/cli"
	"github.com/steading-ai/workshop/version"

	"github.com/steading-ai/thresh"
	"github.com/steading-ai/thresh/internal/nativecli"
)

func main() {
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	root, err := nativecli.Root(os.Getenv, version.MainModule(thresh.Version()).String())
	if err != nil {
		// The tables and overrides don't fit together, which no argument
		// changes: every command fails with the error.
		root = &cobra.Command{
			Use: "thresh", Args: cobra.ArbitraryArgs, DisableFlagParsing: true,
			RunE: func(*cobra.Command, []string) error { return err },
		}
	}
	return cli.Run(root, args, os.Stdin, os.Stdout, os.Stderr)
}
