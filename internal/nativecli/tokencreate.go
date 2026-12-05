package nativecli

import (
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/spf13/cobra"
	"github.com/steading-ai/workshop/cli"
	"google.golang.org/protobuf/types/known/timestamppb"

	threshv1 "github.com/steading-ai/thresh/gen/thresh/v1"
	"github.com/steading-ai/thresh/gen/thresh/v1/threshv1connect"
)

// tokenCreate replaces the generated "token create", which surfacecli
// refuses to build: CreateTokenRequest's resource field is named token, as
// AIP-133 names a create request's field after its resource, and --token is
// the root flag that carries the caller's own token. This command takes the
// new token's fields as flags of their own.
func tokenCreate(conn *Connection) *cobra.Command {
	var (
		description, scope, expires, requestID string
		pipelines                              []string
		expiresAt                              time.Time
	)
	names := []string{"read", "submit", "operate"}
	scopes := map[string]threshv1.Scope{
		names[0]: threshv1.Scope_SCOPE_READ, names[1]: threshv1.Scope_SCOPE_SUBMIT, names[2]: threshv1.Scope_SCOPE_OPERATE,
	}
	cmd := &cobra.Command{
		Use:   "create",
		Short: "Issue a native API token, whose bearer is returned only now",
		Args: func(*cobra.Command, []string) error {
			if description == "" {
				return fmt.Errorf("--description is required")
			}
			if _, ok := scopes[scope]; !ok {
				return fmt.Errorf("--scope is one of %s, not %q", strings.Join(names, ", "), scope)
			}
			if expires != "" {
				at, err := time.Parse(time.RFC3339, expires)
				if err != nil {
					return fmt.Errorf("--expires-at is an RFC 3339 time: %w", err)
				}
				expiresAt = at
			}
			return nil
		},
		RunE: func(cmd *cobra.Command, _ []string) error {
			t := &threshv1.Token{Description: description, Scope: scopes[scope], PipelineSlugs: pipelines}
			if !expiresAt.IsZero() {
				t.ExpiresAt = timestamppb.New(expiresAt)
			}
			key, minted := requestID, ""
			if key == "" {
				key = uuid.NewString()
				minted = key
			}
			res, err := threshv1connect.NewOperatorServiceClient(conn.Client()).CreateToken(cmd.Context(), &threshv1.CreateTokenRequest{Token: t, RequestId: key})
			if err != nil {
				return cli.Minted(err, minted)
			}
			p := cli.PrinterFrom(cmd)
			if minted == "" {
				return p.Print(res)
			}
			return p.PrintMinted(res, "request_id", minted)
		},
	}
	f := cmd.Flags()
	f.StringVar(&description, "description", "", "who or what uses the token (required)")
	f.StringVar(&scope, "scope", "", "what the token may do: one of "+strings.Join(names, ", ")+" (required)")
	f.StringSliceVar(&pipelines, "pipeline-slugs", nil, "restrict the token to these pipelines' builds; none allows every pipeline")
	f.StringVar(&expires, "expires-at", "", "when the token stops working, as RFC 3339; none means never")
	f.StringVar(&requestID, "request-id", "", "the idempotency key; one is minted, and printed, when none is given")
	return cmd
}
