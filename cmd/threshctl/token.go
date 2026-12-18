package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"time"

	"github.com/steading-ai/thresh/internal/creds/apitoken"
	"github.com/steading-ai/thresh/internal/domain/ids"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/store/items"
)

// runToken issues a native API token straight into a table and prints its
// bearer, once: how a deployment gets its first operator token, which
// nothing else can issue (docs/security.md "Native API token"). Every
// later token is issued with OperatorService.CreateToken.
func runToken(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("token", flag.ContinueOnError)
	fs.SetOutput(stderr)
	table := fs.String("table", defs.Thresh.Name, "the table to issue the token into")
	scopes := fs.String("scopes", "operate", "the token's scope: read, submit or operate")
	description := fs.String("description", "bootstrap operator token", "who or what uses the token")
	var pipelines []string
	fs.Func("pipeline", "restrict the token to the pipeline with this slug; repeat for more", func(slug string) error {
		pipelines = append(pipelines, slug)
		return nil
	})
	if err := fs.Parse(args); err != nil || fs.NArg() != 0 {
		_, _ = fmt.Fprintln(stderr, errUsage)
		return 2
	}
	scope, err := apitoken.ParseScope(*scopes)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, "threshctl token:", err)
		return 2
	}
	t, err := openTable(ctx, *table)
	if err == nil {
		svc := &apitoken.Service{Store: items.APITokens{Table: t}, NewID: func() string { return ids.ULID(time.Now()) }}
		var bearer string
		if _, bearer, err = svc.Issue(ctx, apitoken.Token{Description: *description, Scope: scope, Pipelines: pipelines}, nil); err == nil {
			_, err = fmt.Fprintln(stdout, bearer)
		}
	}
	if err != nil {
		_, _ = fmt.Fprintln(stderr, "threshctl token:", err)
		return 1
	}
	return 0
}
