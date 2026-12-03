// Command provision creates the resources internal/infra/defs describes in
// a running local stack and brings existing ones into line, changing
// nothing that already matches.
//
//	go run ./internal/tools/provision
//
// The stack is THRESH_PROJECT, or the checkout's current stack.
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"

	"github.com/steading-ai/thresh/internal/adapters/provision"
	"github.com/steading-ai/thresh/internal/devstack"
)

func main() { os.Exit(run()) }

func run() int {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	root, err := devstack.Root()
	if err != nil {
		return fail(err)
	}
	project := os.Getenv("THRESH_PROJECT")
	if project == "" {
		if project, err = devstack.Current(root); err != nil {
			return fail(fmt.Errorf("no THRESH_PROJECT and no current stack: %w", err))
		}
	}
	e, err := devstack.Load(root, project)
	if err != nil {
		return fail(err)
	}
	created, err := provision.Run(ctx, provision.NewClients(e.Provision(), devstack.Credentials()))
	for _, c := range created {
		fmt.Printf("provision: made %s %s match its definition\n", c.Kind, c.Name)
	}
	if err != nil {
		return fail(err)
	}
	if len(created) == 0 {
		fmt.Println("provision: nothing to change")
	}
	return 0
}

func fail(err error) int {
	fmt.Fprintln(os.Stderr, "provision:", err)
	return 1
}
